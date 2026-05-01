use crate::rpc::ResilientService;
use tower::Service;
use futures::{StreamExt, stream};
use alloy::rpc::types::eth::Log;
use alloy::primitives::{Address, B256};
use serde_json::json;
use anyhow::Result;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, AtomicU64, Ordering};
use tokio::time::Instant;

pub struct LogFetcher {
    service: ResilientService,
    concurrency: Arc<AtomicUsize>,
    chunk_size: Arc<AtomicU64>,
}

impl LogFetcher {
    pub fn new(service: ResilientService, initial_concurrency: usize, initial_chunk_size: u64) -> Self {
        Self { 
            service, 
            concurrency: Arc::new(AtomicUsize::new(initial_concurrency)),
            chunk_size: Arc::new(AtomicU64::new(initial_chunk_size)),
        }
    }

    #[tracing::instrument(skip(self, topics, address), fields(start_block = start_block, end_block = end_block))]
    pub async fn fetch_logs(
        &self, 
        start_block: u64, 
        end_block: u64, 
        topics: Vec<B256>,
        address: Option<Address>
    ) -> Result<Vec<Log>> {
        let current_chunk_size = self.chunk_size.load(Ordering::Relaxed);
        tracing::info!("Fetching logs for range {} - {} (chunk size: {})", start_block, end_block, current_chunk_size);
        
        let chunks = (start_block..=end_block).step_by(current_chunk_size as usize);
        let topics_ref = Arc::new(topics);
        
        let logs = stream::iter(chunks)
            .map(|chunk_start| {
                let mut service = self.service.clone();
                let chunk_end = std::cmp::min(chunk_start + current_chunk_size - 1, end_block);
                let topics = topics_ref.clone();
                let address = address;
                let concurrency = self.concurrency.clone();
                let chunk_size_atomic = self.chunk_size.clone();
                
                async move {
                    let now = Instant::now();
                    let mut params = json!({
                        "fromBlock": format!("0x{:x}", chunk_start),
                        "toBlock": format!("0x{:x}", chunk_end),
                        "topics": [*topics]
                    });
                    
                    if let Some(addr) = address {
                        params["address"] = json!(addr);
                    }

                    let req = json!({
                        "jsonrpc": "2.0",
                        "method": "eth_getLogs",
                        "params": [params],
                        "id": chunk_start
                    });
                    
                    let res = service.call(req).await;
                    let latency = now.elapsed();

                    match res {
                        Ok(val) => {
                            if latency.as_millis() < 300 {
                                concurrency.fetch_add(1, Ordering::Relaxed);
                            }
                            
                            let result = val.get("result").unwrap_or(&serde_json::Value::Null);
                            if result.is_null() {
                                return Ok(Vec::new());
                            }

                            // Use simd-json via serde integration for faster decoding
                            let logs: Vec<Log> = serde_json::from_value(result.clone())?;
                            
                            // Adaptive chunking logic
                            if logs.is_empty() {
                                // Double chunk size if empty, up to 50k
                                chunk_size_atomic.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |curr| {
                                    Some(std::cmp::min(50000, curr.saturating_mul(2)))
                                }).ok();
                            } else if logs.len() > 5000 {
                                // Halve if too many logs
                                chunk_size_atomic.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |curr| {
                                    Some(std::cmp::max(100, curr / 2))
                                }).ok();
                            }

                            Ok::<Vec<Log>, anyhow::Error>(logs)
                        }
                        Err(e) => {
                            let curr = concurrency.load(Ordering::Relaxed);
                            concurrency.store(std::cmp::max(1, curr / 2), Ordering::Relaxed);
                            Err(e)
                        }
                    }
                }
            })
            .buffer_unordered(self.concurrency.load(Ordering::Relaxed))
            .collect::<Vec<Result<Vec<Log>>>>()
            .await;
            
        let mut all_logs = Vec::with_capacity(logs.len() * 10);
        for res in logs {
            all_logs.extend(res?);
        }
        Ok(all_logs)
    }
}
