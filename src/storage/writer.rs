use arrow::array::{StringArray, UInt64Array, RecordBatch, FixedSizeBinaryBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use parquet::arrow::arrow_writer::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::fs::File;
use std::sync::Arc;
use anyhow::Result;
use tokio::sync::mpsc;
use tokio::time::interval;
use std::time::Duration;
use std::path::PathBuf;

pub struct RollingWriter {
    pub schema: Arc<Schema>,
    output_dir: PathBuf,
    current_writer: Option<ArrowWriter<File>>,
    current_size: u64,
    max_file_size: u64,
    prefix: String,
}

#[derive(Debug, Clone)]
pub struct EventData {
    pub chain_id: u64,
    pub address: alloy::primitives::Address,
    pub from: String,
    pub to: String,
    pub value: [u8; 32],
    pub block_number: u64,
    pub abi_hash: String,
}

impl RollingWriter {
    pub fn new(output_dir: PathBuf, schema: Arc<Schema>, prefix: String) -> Self {
        if !output_dir.exists() {
            let _ = std::fs::create_dir_all(&output_dir);
        }
        Self {
            schema,
            output_dir,
            current_writer: None,
            current_size: 0,
            max_file_size: 512 * 1024 * 1024,
            prefix,
        }
    }

    fn init_new_file(&mut self) -> Result<()> {
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs();
        let path = self.output_dir.join(format!("{}_{}.parquet", self.prefix, timestamp));
        let file = File::create(&path)?;
        
        let props = WriterProperties::builder()
            .set_dictionary_enabled(true)
            .set_compression(parquet::basic::Compression::SNAPPY)
            .build();

        let writer = ArrowWriter::try_new(file, self.schema.clone(), Some(props))?;
        self.current_writer = Some(writer);
        self.current_size = 0;
        Ok(())
    }

    pub fn write_record_batch(&mut self, batch: RecordBatch) -> Result<()> {
        if self.current_writer.is_none() {
            self.init_new_file()?;
        }

        let writer = self.current_writer.as_mut().unwrap();
        writer.write(&batch)?;
        
        // Update size estimate
        self.current_size += batch.get_array_memory_size() as u64;

        if self.current_size >= self.max_file_size {
            self.close_current()?;
        }

        Ok(())
    }

    fn close_current(&mut self) -> Result<()> {
        if let Some(writer) = self.current_writer.take() {
            writer.close()?;
        }
        Ok(())
    }

    pub async fn close(mut self) -> Result<()> {
        self.close_current()?;
        Ok(())
    }
}

pub struct Batcher {
    event_writers: std::collections::HashMap<String, RollingWriter>,
    tx_writer: RollingWriter,
    call_writers: std::collections::HashMap<String, RollingWriter>,
    db: Arc<crate::config::ConfigDb>,
    receiver: mpsc::Receiver<crate::types::IngestedData>,
    commit_tx: mpsc::Sender<crate::types::CommitSignal>,
    buffer: Vec<crate::types::IngestedData>,
    max_batch_size: usize,
    finality_threshold: u64,
    output_dir: PathBuf,
}

impl Batcher {
    pub fn new(
        output_dir: PathBuf, 
        receiver: mpsc::Receiver<crate::types::IngestedData>,
        commit_tx: mpsc::Sender<crate::types::CommitSignal>,
        db: Arc<crate::config::ConfigDb>,
    ) -> Self {
        let _event_schema = Arc::new(Schema::new(vec![
            Field::new("from", DataType::Utf8, false),
            Field::new("to", DataType::Utf8, false),
            Field::new("value", DataType::FixedSizeBinary(32), false),
            Field::new("block_number", DataType::UInt64, false),
        ]));

        let tx_schema = Arc::new(Schema::new(vec![
            Field::new("hash", DataType::Utf8, false),
            Field::new("from", DataType::Utf8, false),
            Field::new("to", DataType::Utf8, true),
            Field::new("value", DataType::FixedSizeBinary(32), false),
            Field::new("block_number", DataType::UInt64, false),
            Field::new("gas_used", DataType::UInt64, false),
            Field::new("input", DataType::Utf8, false),
        ]));

        Self {
            event_writers: std::collections::HashMap::new(),
            tx_writer: RollingWriter::new(output_dir.join("transactions"), tx_schema, "transactions".to_string()),
            call_writers: std::collections::HashMap::new(),
            db,
            receiver,
            commit_tx,
            buffer: Vec::with_capacity(10000),
            max_batch_size: 10000,
            finality_threshold: 64,
            output_dir,
        }
    }

    pub async fn run(mut self, chain_tips: Arc<dashmap::DashMap<u64, u64>>) -> Result<()> {
        let mut ticker = interval(Duration::from_secs(5));
        loop {
            tokio::select! {
                res = self.receiver.recv() => {
                    match res {
                        Some(data) => {
                            self.buffer.push(data);
                            if self.buffer.len() >= self.max_batch_size {
                                self.flush()?;
                            }
                        }
                        None => {
                            if !self.buffer.is_empty() {
                                self.flush()?;
                            }
                            self.finalize(&chain_tips).await?;
                            for (_, w) in self.event_writers {
                                w.close().await?;
                            }
                            for (_, w) in self.call_writers {
                                w.close().await?;
                            }
                            self.tx_writer.close().await?;
                            break;
                        }
                    }
                }
                _ = ticker.tick() => {
                    if !self.buffer.is_empty() {
                        self.flush()?;
                    }
                    self.finalize(&chain_tips).await?;
                }
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        
        let events: Vec<_> = self.buffer.iter().filter_map(|d| {
            if let crate::types::IngestedData::Event(e) = d { Some(e.clone()) } else { None }
        }).collect();

        // For now, only events go to hot storage for confirmation.
        if !events.is_empty() {
            self.db.insert_hot_events(&events)?;
        }

        // Transactions are finalized immediately in this simple impl 
        let txs: Vec<_> = self.buffer.iter().filter_map(|d| {
            if let crate::types::IngestedData::Transaction(t) = d { Some(t.clone()) } else { None }
        }).collect();

        if !txs.is_empty() {
            self.write_transactions(&txs)?;
        }

        let calls: Vec<_> = self.buffer.iter().filter_map(|d| {
            if let crate::types::IngestedData::Call(c) = d { Some(c.clone()) } else { None }
        }).collect();

        if !calls.is_empty() {
            self.write_calls(&calls)?;
        }

        self.buffer.clear();
        Ok(())
    }

    fn write_transactions(&mut self, txs: &[crate::types::TransactionData]) -> Result<()> {
        use rayon::prelude::*;
        let len = txs.len();
        let (hashes, (froms, (tos, (values, (blocks, (gas, inputs)))))): (Vec<_>, (Vec<_>, (Vec<_>, (Vec<_>, (Vec<_>, (Vec<_>, Vec<_>)))))) = txs.par_iter().map(|t| {
            (t.hash.clone(), (t.from.clone(), (t.to.clone().unwrap_or_default(), (t.value, (t.block_number, (t.gas_used, t.input.clone()))))))
        }).unzip();

        let mut value_builder = FixedSizeBinaryBuilder::with_capacity(len, 32);
        for v in values {
            value_builder.append_value(&v)?;
        }

        let batch = RecordBatch::try_new(
            self.tx_writer.schema.clone(),
            vec![
                Arc::new(StringArray::from(hashes)),
                Arc::new(StringArray::from(froms)),
                Arc::new(StringArray::from(tos)),
                Arc::new(value_builder.finish()),
                Arc::new(UInt64Array::from(blocks)),
                Arc::new(UInt64Array::from(gas)),
                Arc::new(StringArray::from(inputs)),
            ],
        )?;

        self.tx_writer.write_record_batch(batch)
    }

    fn write_calls(&mut self, calls: &[crate::types::CallData]) -> Result<()> {
        let mut groups: std::collections::HashMap<String, Vec<crate::types::CallData>> = std::collections::HashMap::new();
        for c in calls {
            groups.entry(c.function_name.clone()).or_default().push(c.clone());
        }

        for (name, group) in groups {
            let len = group.len();
            let mut hash = Vec::with_capacity(len);
            let mut from = Vec::with_capacity(len);
            let mut to = Vec::with_capacity(len);
            let mut params = Vec::with_capacity(len);
            let mut blocks = Vec::with_capacity(len);

            for c in group {
                hash.push(c.hash);
                from.push(c.from);
                to.push(c.to);
                params.push(c.params_json);
                blocks.push(c.block_number);
            }

            let writer = self.call_writers.entry(name.clone()).or_insert_with(|| {
                let schema = Arc::new(Schema::new(vec![
                    Field::new("hash", DataType::Utf8, false),
                    Field::new("from", DataType::Utf8, false),
                    Field::new("to", DataType::Utf8, false),
                    Field::new("params", DataType::Utf8, false),
                    Field::new("block_number", DataType::UInt64, false),
                ]));
                RollingWriter::new(self.output_dir.join("calls"), schema, format!("calls_{}", name))
            });

            let batch = RecordBatch::try_new(
                writer.schema.clone(),
                vec![
                    Arc::new(StringArray::from(hash)),
                    Arc::new(StringArray::from(from)),
                    Arc::new(StringArray::from(to)),
                    Arc::new(StringArray::from(params)),
                    Arc::new(UInt64Array::from(blocks)),
                ],
            )?;

            writer.write_record_batch(batch)?;
        }
        Ok(())
    }

    async fn finalize(&mut self, chain_tips: &dashmap::DashMap<u64, u64>) -> Result<()> {
        for entry in chain_tips.iter() {
            let chain_id = *entry.key();
            let tip = *entry.value();
            
            if tip < self.finality_threshold { continue; }
            let max_finalized_block = tip - self.finality_threshold;
            
            let events = self.db.get_finalized_events(chain_id, max_finalized_block)?;
            if events.is_empty() { continue; }
            
            // Group by hash
            let mut groups: std::collections::HashMap<String, Vec<crate::storage::EventData>> = std::collections::HashMap::new();
            for e in events.iter() {
                groups.entry(e.abi_hash.clone()).or_default().push(e.clone());
            }

            use rayon::prelude::*;
            for (hash, group_events) in groups {
                let len = group_events.len();
                let (from, (to, (values, blocks))): (Vec<_>, (Vec<_>, (Vec<_>, Vec<_>))) = group_events.par_iter().map(|e| {
                    (e.from.clone(), (e.to.clone(), (e.value, e.block_number)))
                }).unzip();

                let mut value_builder = FixedSizeBinaryBuilder::with_capacity(len, 32);
                for v in values {
                    value_builder.append_value(&v)?;
                }

                let writer = self.event_writers.entry(hash.clone()).or_insert_with(|| {
                    let schema = Arc::new(Schema::new(vec![
                        Field::new("from", DataType::Utf8, false),
                        Field::new("to", DataType::Utf8, false),
                        Field::new("value", DataType::FixedSizeBinary(32), false),
                        Field::new("block_number", DataType::UInt64, false),
                    ]));
                    RollingWriter::new(self.output_dir.join("events"), schema, format!("events_v{}", hash))
                });

                let batch = RecordBatch::try_new(
                    writer.schema.clone(),
                    vec![
                        Arc::new(StringArray::from(from)),
                        Arc::new(StringArray::from(to)),
                        Arc::new(value_builder.finish()),
                        Arc::new(UInt64Array::from(blocks)),
                    ],
                )?;

                writer.write_record_batch(batch)?;
            }
            
            // Send commit signals
            let mut commits = std::collections::HashMap::new();
            for e in &events {
                let key = (e.chain_id, e.address);
                let entry = commits.entry(key).or_insert(0u64);
                if e.block_number > *entry {
                    *entry = e.block_number;
                }
            }

            for ((chain_id, address), block_height) in commits {
                let _ = self.commit_tx.send(crate::types::CommitSignal {
                    chain_id: crate::types::ChainId(chain_id),
                    address,
                    block_height: crate::types::BlockHeight(block_height),
                }).await;
            }

            self.db.delete_hot_events(chain_id, max_finalized_block)?;
        }
        Ok(())
    }
}
