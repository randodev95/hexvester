use crate::config::{ConfigDb, TrackedAddress};
use crate::rpc::{RpcRegistry, MultiNodeProvider, ResilientService};
use crate::ingestion::{LogFetcher, LiveSubscriber};
use crate::decode::EventRouter;
use tokio::sync::mpsc;
use std::sync::Arc;
use anyhow::Result;
use std::time::Duration;

pub struct IndexerDaemon {
    db: Arc<ConfigDb>,
    router: Arc<EventRouter>,
    tx: mpsc::Sender<crate::types::IngestedData>,
    chain_senders: std::collections::HashMap<u64, mpsc::Sender<TrackedAddress>>,
    chain_tips: Arc<dashmap::DashMap<u64, u64>>,
}

impl IndexerDaemon {
    pub fn new(
        db: Arc<ConfigDb>, 
        router: Arc<EventRouter>, 
        tx: mpsc::Sender<crate::types::IngestedData>,
        commit_rx: mpsc::Receiver<crate::types::CommitSignal>,
        chain_tips: Arc<dashmap::DashMap<u64, u64>>,
    ) -> Self {
        let db_clone = db.clone();
        
        // Spawn watermark reconciliation listener
        tokio::spawn(async move {
            let mut rx = commit_rx;
            while let Some(signal) = rx.recv().await {
                let _ = db_clone.update_checkpoint(signal.address, signal.chain_id.0, signal.block_height.0);
                tracing::debug!("💾 Checkpoint committed for {} at block {}", signal.address, signal.block_height);
            }
        });

        Self {
            db,
            router,
            tx,
            chain_senders: std::collections::HashMap::new(),
            chain_tips,
        }
    }

    pub async fn run(&mut self) -> Result<()> {
        let mut active_addresses = std::collections::HashSet::new();

        loop {
            let addresses = self.db.get_addresses()?;
            let mut chains_to_start = std::collections::HashMap::new();

            for addr in addresses {
                let key = (addr.chain_id, addr.address);
                if active_addresses.insert(key) {
                    // New address found
                    if let Some(sender) = self.chain_senders.get(&addr.chain_id) {
                        let _ = sender.send(addr).await;
                    } else {
                        chains_to_start.entry(addr.chain_id).or_insert_with(Vec::new).push(addr);
                    }
                }
            }

            for (chain_id, initial_addresses) in chains_to_start {
                let (chain_tx, chain_rx) = mpsc::channel(100);
                self.chain_senders.insert(chain_id, chain_tx);

                let db = self.db.clone();
                let router = self.router.clone();
                let event_tx = self.tx.clone();
                let tips = self.chain_tips.clone();
                
                tokio::spawn(async move {
                    tracing::info!("🚀 Starting manager for Chain ID: {}", chain_id);
                    if let Err(e) = Self::manage_chain(db, chain_id, initial_addresses, chain_rx, router, event_tx, tips).await {
                        tracing::error!("❌ Chain manager {} failed: {}", chain_id, e);
                    }
                });
            }

            tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
        }
    }

    async fn manage_chain(
        db: Arc<ConfigDb>, 
        chain_id: u64, 
        initial_addresses: Vec<TrackedAddress>,
        mut new_address_rx: mpsc::Receiver<TrackedAddress>,
        router: Arc<EventRouter>,
        event_tx: mpsc::Sender<crate::types::IngestedData>,
        chain_tips: Arc<dashmap::DashMap<u64, u64>>,
    ) -> Result<()> {
        let http_urls = RpcRegistry::update_and_get_rpcs(&db, chain_id).await?;
        let wss_urls = RpcRegistry::get_wss_rpcs(&db, chain_id)?;
        
        let provider = Arc::new(MultiNodeProvider::new(http_urls));
        let service = ResilientService::new(provider.clone());
        let fetcher = Arc::new(LogFetcher::new(service, 5, 1000));

        // Start Block/Transaction worker
        let block_tx = event_tx.clone();
        let block_provider = provider.clone();
        let tips_clone = chain_tips.clone();
        let block_router = router.clone();
        tokio::spawn(async move {
            let mut last_processed = 0;
            loop {
                if let Some(tip) = tips_clone.get(&chain_id).map(|r| *r.value()) {
                    if last_processed == 0 { last_processed = tip.saturating_sub(1); }
                    
                    for b in (last_processed + 1)..=tip {
                        tracing::debug!("📦 Indexing block {} transactions", b);
                        if let Ok(Some(block)) = block_provider.get_block_by_number(b.into(), true).await {
                            for tx in block.transactions.into_transactions() {
                                let hash = tx.hash.to_string();
                                let from = tx.from.to_string();
                                let to = tx.to.clone().map(|a: alloy::primitives::Address| a.to_string());
                                let input = tx.input.to_string();
                                let block_number = b;

                                // Send raw transaction
                                let _ = block_tx.send(crate::types::IngestedData::Transaction(crate::types::TransactionData {
                                    chain_id,
                                    hash: hash.clone(),
                                    from: from.clone(),
                                    to: to.clone(),
                                    value: tx.value.to_be_bytes(),
                                    block_number,
                                    gas_used: 21000,
                                    input: input.clone(),
                                })).await;

                                // Try to decode if directed to a tracked contract
                                if let Some(to_addr) = &to {
                                    if let Ok(decoded) = block_router.route_call(to_addr, &tx.input) {
                                        let _ = block_tx.send(crate::types::IngestedData::Call(crate::types::CallData {
                                            chain_id,
                                            hash: hash.clone(),
                                            from: from.clone(),
                                            to: to_addr.clone(),
                                            function_name: decoded.name,
                                            params_json: serde_json::to_string(&decoded.params).unwrap_or_default(),
                                            block_number,
                                        })).await;
                                    }
                                }
                            }
                        }
                        last_processed = b;
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });

        for addr in initial_addresses {
            Self::spawn_address_task(addr, chain_id, provider.clone(), fetcher.clone(), router.clone(), event_tx.clone(), chain_tips.clone());
        }

        let mut live_task: Option<tokio::task::JoinHandle<()>> = None;

        loop {
            tokio::select! {
                Some(new_addr) = new_address_rx.recv() => {
                    Self::spawn_address_task(new_addr, chain_id, provider.clone(), fetcher.clone(), router.clone(), event_tx.clone(), chain_tips.clone());
                }
                _ = tokio::time::sleep(tokio::time::Duration::from_secs(1)), if live_task.is_none() => {
                    if !wss_urls.is_empty() {
                        let wss_url = wss_urls[0].clone();
                        let f_clone = fetcher.clone();
                        let _db_clone = db.clone();
                        let handle = tokio::spawn(async move {
                            let mut subscriber = LiveSubscriber::new(wss_url, f_clone, None);
                            tracing::info!("📡 Live subscriber connected for Chain {}", chain_id);
                            
                            let _ = subscriber.subscribe(move |_block, _logs| {
                                // TODO: Update checkpoints on live blocks
                            }).await;
                        });
                        live_task = Some(handle);
                    }
                }
            }
        }
    }

    fn spawn_address_task(
        addr: TrackedAddress,
        chain_id: u64,
        provider: Arc<MultiNodeProvider>,
        fetcher: Arc<LogFetcher>,
        router: Arc<EventRouter>,
        tx: mpsc::Sender<crate::types::IngestedData>,
        chain_tips: Arc<dashmap::DashMap<u64, u64>>,
    ) {
        tokio::spawn(async move {
            if let Some(abi) = &addr.abi_json {
                let _ = router.register_abi(addr.address.to_string(), abi);
            }

            // Persistent Catch-up
            let current_head = match provider.get_block_number().await {
                Ok(n) => {
                    chain_tips.insert(chain_id, n);
                    n
                },
                Err(e) => {
                    eprintln!("❌ Failed to get current block head for Chain {}: {}", chain_id, e);
                    return;
                }
            };

            let checkpoint = if addr.last_synced_block == 0 { 
                addr.start_block 
            } else { 
                addr.last_synced_block + 1
            };
            if checkpoint < current_head {
                tracing::info!("🚜 Backfilling {} from block {} to {}", addr.address, checkpoint, current_head);
                if let Ok(logs) = fetcher.fetch_logs(checkpoint, current_head, vec![], Some(addr.address)).await {
                    let processed = router.route_logs_parallel(logs);
                    for res in processed {
                        if let Ok(p) = res {
                            let _ = tx.send(crate::types::IngestedData::Event(crate::storage::EventData {
                                chain_id,
                                address: addr.address,
                                from: p.event.name,
                                to: p.address,
                                value: [0; 32],
                                block_number: p.block_number,
                                abi_hash: addr.abi_hash.clone().unwrap_or_default(),
                            })).await;
                        }
                    }
                }
            }
            tracing::info!("✅ Caught up {} for Chain {}", addr.address, chain_id);
        });
    }
}
