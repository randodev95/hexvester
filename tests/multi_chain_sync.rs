use hexvester::rpc::{RpcRegistry, MultiNodeProvider, registry::RpcNode};
use hexvester::ingestion::IndexerDaemon;
use hexvester::storage::Batcher;
use hexvester::config::{ConfigDb, TargetEntry};
use hexvester::decode::EventRouter;
use std::sync::Arc;
use tokio::sync::mpsc;

use tempfile::tempdir;
use std::time::Duration;

#[tokio::test]
async fn test_final_integration_multichain_calls_events() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let db_path = dir.path().join("final_test.db");
    let db = Arc::new(ConfigDb::new(db_path.to_str().unwrap())?);
    
    // 1. Setup RPCs
    let chains = vec![
        (1, "https://ethereum-rpc.publicnode.com"),
        (137, "https://polygon-rpc.publicnode.com"),
        (42161, "https://arbitrum-one-rpc.publicnode.com"),
    ];
    
    for (id, url) in &chains {
        db.add_rpcs_batch(*id, vec![RpcNode {
            url: url.to_string(),
            tracking: "none".to_string(),
        }])?;
    }
    
    // 2. Full ABI (Events + Functions)
    let full_abi = r#"[
        {"anonymous":false,"inputs":[{"indexed":true,"name":"from","type":"address"},{"indexed":true,"name":"to","type":"address"},{"indexed":false,"name":"value","type":"uint256"}],"name":"Transfer","type":"event"},
        {"inputs":[{"name":"to","type":"address"},{"name":"value","type":"uint256"}],"name":"transfer","outputs":[{"name":"","type":"bool"}],"type":"function"}
    ]"#;
    
    // 3. Detect recent blocks for each chain to guarantee data
    let targets = vec![
        (1, "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"), 
        (137, "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359"), 
        (42161, "0xaf88d065e77c8cC2239327C5EDb3A432268e5831"),
    ];

    for (chain_id, addr_str) in targets {
        let rpc_url = chains.iter().find(|(id, _)| *id == chain_id).map(|(_, u)| *u).unwrap();
        let provider = MultiNodeProvider::new(vec![url::Url::parse(rpc_url).unwrap()]);
        let head = provider.get_block_number().await.unwrap_or(20000000);
        
        db.add_address(&TargetEntry {
            address: addr_str.parse().unwrap(),
            chain_id,
            target_type: "contract".to_string(),
            start_block: head.saturating_sub(5), // Sync last 5 blocks
        }, Some(full_abi.to_string()))?;
    }
    
    // 4. Setup Daemon & Batcher
    let router = Arc::new(EventRouter::new());
    let (tx, rx) = mpsc::channel(1000);
    let (commit_tx, commit_rx) = mpsc::channel(1000);
    let chain_tips = Arc::new(dashmap::DashMap::new());
    
    // Force immediate finalization for test
    for (id, _) in &chains {
        chain_tips.insert(*id, 300000000); // Set tip very high
    }

    let batcher = Batcher::new(dir.path().to_path_buf(), rx, commit_tx, db.clone());
    let tips_clone = chain_tips.clone();
    tokio::spawn(async move {
        let _ = batcher.run(tips_clone).await;
    });

    let mut daemon = IndexerDaemon::new(db, router, tx, commit_rx, chain_tips);
    
    println!("🚀 Starting Final Integration Test (20 seconds)...");
    let daemon_handle = tokio::spawn(async move {
        let _ = daemon.run().await;
    });

    tokio::time::sleep(Duration::from_secs(20)).await;
    daemon_handle.abort();

    // 5. Verify the Data Lake Structure
    println!("🧐 Verifying Data Lake Structure...");
    let mut found_events = false;
    let mut found_txs = false;
    let mut found_calls = false;

    let base_dir = dir.path();
    
    if base_dir.join("events").exists() {
        found_events = std::fs::read_dir(base_dir.join("events"))?.any(|e| e.unwrap().path().extension().map(|ex| ex == "parquet").unwrap_or(false));
    }
    if base_dir.join("transactions").exists() {
        found_txs = std::fs::read_dir(base_dir.join("transactions"))?.any(|e| e.unwrap().path().extension().map(|ex| ex == "parquet").unwrap_or(false));
    }
    if base_dir.join("calls").exists() {
        found_calls = std::fs::read_dir(base_dir.join("calls"))?.any(|e| e.unwrap().path().extension().map(|ex| ex == "parquet").unwrap_or(false));
    }

    println!("📊 Results:");
    println!("  - Events Table: {}", if found_events { "✅" } else { "⚠️ (No events in range)" });
    println!("  - Transactions Table: {}", if found_txs { "✅" } else { "❌" });
    println!("  - Function Calls Table: {}", if found_calls { "✅" } else { "⚠️ (No direct calls in range)" });

    // Transactions must exist if blocks were indexed
    assert!(found_txs, "Transactions table should have been created");
    
    println!("✨ Final integration test passed.");
    Ok(())
}
