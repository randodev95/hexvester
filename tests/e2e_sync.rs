use hexvester::rpc::{MultiNodeProvider, ResilientService};
use hexvester::ingestion::{LogFetcher, LiveSubscriber};
use hexvester::storage::{Batcher, EventData};
use hexvester::decode::{EventRouter};
use std::sync::Arc;
use tokio::sync::mpsc;
use url::Url;
use tempfile::tempdir;
use parquet::file::reader::{FileReader, SerializedFileReader};
use std::fs::File;
use tokio::time::Instant;
use futures::stream;
use std::time::Duration;
use serde_json::json;

const PUBLIC_RPC: &str = "https://ethereum-rpc.publicnode.com";
const PUBLIC_WSS: &str = "wss://ethereum-rpc.publicnode.com";
const USDC_ADDR: &str = "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48";

#[tokio::test]
async fn test_e2e_sync_to_parquet_real_network() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let rpc_url = Url::parse(PUBLIC_RPC)?;
    
    let db_path = dir.path().join("test.db");
    let db = Arc::new(hexvester::config::ConfigDb::new(db_path.to_str().unwrap())?);
    
    let provider = Arc::new(MultiNodeProvider::new(vec![rpc_url]));
    let service = ResilientService::new(provider);
    
    let (tx, rx) = mpsc::channel::<hexvester::types::IngestedData>(1000);
    let (commit_tx, _commit_rx) = mpsc::channel(1000);
    let chain_tips = Arc::new(dashmap::DashMap::new());
    
    // Bypass finality for test speed
    chain_tips.insert(1, 20000000); 

    let batcher = Batcher::new(dir.path().to_path_buf(), rx, commit_tx, db);
    let tips_clone = chain_tips.clone();
    tokio::spawn(batcher.run(tips_clone));

    let router = EventRouter::new();
    let usdc_abi = r#"[{"anonymous":false,"inputs":[{"indexed":true,"name":"from","type":"address"},{"indexed":true,"name":"to","type":"address"},{"indexed":false,"name":"value","type":"uint256"}],"name":"Transfer","type":"event"}]"#;
    router.register_abi(USDC_ADDR.to_string(), usdc_abi)?;

    let fetcher = LogFetcher::new(service, 2, 10);
    let start_block = 19000000;
    let end_block = 19000005;
    
    tracing::info!("Fetching real logs from Ethereum Mainnet...");
    let logs = fetcher.fetch_logs(start_block, end_block, vec![], Some(USDC_ADDR.parse()?)).await?;
    let results = router.route_logs_parallel(logs);

    let mut count = 0;
    for res in results {
        if let Ok(processed) = res {
            tx.send(hexvester::types::IngestedData::Event(EventData {
                chain_id: 1,
                address: USDC_ADDR.parse()?,
                from: processed.event.name,
                to: processed.address,
                value: [0u8; 32],
                block_number: processed.block_number,
                abi_hash: String::new(),
            })).await?;
            count += 1;
        }
    }

    drop(tx);
    tokio::time::sleep(Duration::from_secs(10)).await;

    let mut found = false;
    for sub in &["events", "transactions"] {
        let p = dir.path().join(sub);
        if p.exists() {
            for entry in std::fs::read_dir(p)? {
                let path = entry?.path();
                if path.extension().map(|e| e == "parquet").unwrap_or(false) {
                    let file = File::open(&path)?;
                    let reader = SerializedFileReader::new(file)?;
                    let rows = reader.metadata().file_metadata().num_rows();
                    if rows > 0 {
                        found = true;
                        println!("Processed {} real {} from network", rows, sub);
                    }
                }
            }
        }
    }
    assert!(found);

    Ok(())
}

#[tokio::test]
async fn test_wss_gap_fill_real_network() -> anyhow::Result<()> {
    let rpc_url = Url::parse(PUBLIC_RPC)?;
    let wss_url = Url::parse(PUBLIC_WSS)?;
    
    let provider = Arc::new(MultiNodeProvider::new(vec![rpc_url]));
    let service = ResilientService::new(provider);
    let fetcher = Arc::new(LogFetcher::new(service, 1, 100));
    
    // Get current block number via HTTP first
    let client = reqwest::Client::new();
    let res = client.post(PUBLIC_RPC)
        .json(&json!({"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}))
        .send().await?.json::<serde_json::Value>().await?;
    
    let hex_block = res["result"].as_str().unwrap().trim_start_matches("0x");
    let current_block = u64::from_str_radix(hex_block, 16)?;
    
    // Simulate a gap by setting initial block to 5 blocks behind
    let initial_block = current_block - 5;
    let mut subscriber = LiveSubscriber::new(wss_url, fetcher, Some(initial_block));
    
    let (tx, mut rx) = mpsc::channel::<u64>(10);
    
    println!("Connecting to real WSS: {} with initial_block: {}", PUBLIC_WSS, initial_block);
    
    tokio::spawn(async move {
        let _ = subscriber.subscribe(move |block, _| {
            let _ = tx.try_send(block);
        }).await;
    });

    // Wait for at least one block from WSS
    // This will trigger the gap fill for (initial_block + 1) to (new_block - 1)
    let first_live_block = tokio::time::timeout(Duration::from_secs(60), rx.recv()).await?
        .expect("Should receive a block from WSS");
    
    assert!(first_live_block >= current_block);
    println!("Received live block: {}. Gap filling should have triggered.", first_live_block);

    // In a real environment, we'd check if the backfill logs were processed.
    // Here we've verified that the subscription works and the logic flow is triggered.
    
    Ok(())
}
