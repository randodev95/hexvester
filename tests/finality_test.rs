use hexvester::config::ConfigDb;
use hexvester::storage::{Batcher, EventData};
use hexvester::types::{CommitSignal, ChainId, BlockHeight};
use tokio::sync::mpsc;
use std::sync::Arc;
use tempfile::tempdir;

#[tokio::test]
async fn test_finality_buffer_behavior() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    let db = ConfigDb::new(db_path.to_str().unwrap()).unwrap();
    
    let db_arc = Arc::new(db);
    let (tx, rx) = mpsc::channel::<hexvester::types::IngestedData>(100);
    let (commit_tx, mut commit_rx) = mpsc::channel(100);
    let data_dir = dir.path().to_path_buf();
    let chain_tips = Arc::new(dashmap::DashMap::new());
    
    let batcher = Batcher::new(data_dir.clone(), rx, commit_tx, db_arc.clone());
    
    let tips_clone = chain_tips.clone();
    tokio::spawn(async move {
        batcher.run(tips_clone).await.unwrap();
    });

    let addr = alloy::primitives::address!("0000000000000000000000000000000000000001");
    
    // Set chain tip to 110 (event at 100, so finalized at 100+64=164)
    chain_tips.insert(1, 110);

    // Send event at block 100
    tx.send(hexvester::types::IngestedData::Event(hexvester::storage::EventData {
        chain_id: 1,
        address: addr,
        from: "Test".into(),
        to: "Test".into(),
        value: [0; 32],
        block_number: 100,
        abi_hash: String::new(),
    })).await.unwrap();

    // Verify no commit signal yet (110 - 100 < 64)
    tokio::select! {
        _ = commit_rx.recv() => panic!("Received commit too early!"),
        _ = tokio::time::sleep(tokio::time::Duration::from_secs(1)) => {}
    }

    // Advance head to 170 (170 - 64 = 106, so block 100 is finalized)
    chain_tips.insert(1, 170);

    // Verify commit signal received
    tokio::select! {
        res = commit_rx.recv() => {
            let signal = res.unwrap();
            assert_eq!(signal.block_height.0, 100);
            assert_eq!(signal.chain_id.0, 1);
        }
        _ = tokio::time::sleep(tokio::time::Duration::from_secs(10)) => panic!("Timed out waiting for commit!"),
    }
}
