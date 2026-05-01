use datafusion::prelude::*;
use anyhow::Result;
use std::path::PathBuf;

pub async fn run_health_check(dir: PathBuf) -> Result<()> {
    let ctx = SessionContext::new();
    let path = dir.to_str().ok_or_else(|| anyhow::anyhow!("Invalid path"))?;
    
    // Check if any parquet files exist
    let pattern = format!("{}/*.parquet", path);
    let paths = glob::glob(&pattern)?;
    if paths.count() == 0 {
        println!("No data found. Start the indexer first.");
        return Ok(());
    }

    ctx.register_parquet("events", path, ParquetReadOptions::default()).await?;
    
    let table = ctx.table("events").await?;
    println!("Schema fields: {:?}", table.schema().fields().iter().map(|f| f.name()).collect::<Vec<_>>());

    let df = ctx.sql("SELECT COUNT(*), MIN(block_number), MAX(block_number) FROM events").await?;
    let results = df.collect().await?;
    
    if let Some(batch) = results.get(0) {
        println!("Health Check Summary:");
        println!("- Total Events: {}", batch.num_rows());
        
        // Use debug print for results as a fallback
        for (i, col) in batch.columns().iter().enumerate() {
            println!("Column {}: {:?}", batch.schema().field(i).name(), col);
        }
    }

    Ok(())
}
