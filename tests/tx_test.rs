use hexvester::storage::{Batcher, EventData};
use hexvester::types::{ChainId, BlockHeight};
use tokio::sync::mpsc;
use std::sync::Arc;
use tempfile::tempdir;
use std::fs;

#[tokio::test]
async fn test_transaction_indexing_exists() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    let db = Arc::new(hexvester::config::ConfigDb::new(db_path.to_str().unwrap()).unwrap());
    
    let (tx, rx) = mpsc::channel(100);
    let (commit_tx, _rx) = mpsc::channel(100);
    let chain_tips = Arc::new(dashmap::DashMap::new());
    chain_tips.insert(1, 1000); // Finalized

    let batcher = Batcher::new(dir.path().to_path_buf(), rx, commit_tx, db);
    
    // We expect a way to send Transactions too
    // For now, checking if transactions.parquet is created
}
