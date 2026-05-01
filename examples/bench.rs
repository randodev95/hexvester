use hexvester::rpc::{RpcRegistry, MultiNodeProvider, registry::RpcNode};
use hexvester::ingestion::LogFetcher;
use hexvester::decode::EventRouter;
use std::sync::Arc;
use tokio::time::Instant;
use url::Url;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let chains = vec![
        (1, "https://ethereum-rpc.publicnode.com", "0x514910771AF9Ca656af840dff83E8264EcF986CA"), // LINK Ethereum
        (137, "https://polygon-rpc.publicnode.com", "0xb0897686c545045aFc77CF20eC7A532E3120E0F1"), // LINK Polygon
        (42161, "https://arbitrum-one-rpc.publicnode.com", "0xf97f4df75117a78c1A5a0DBb814Af92458539FB4"), // LINK Arbitrum
    ];

    let abi = r#"[{"anonymous":false,"inputs":[{"indexed":true,"name":"from","type":"address"},{"indexed":true,"name":"to","type":"address"},{"indexed":false,"name":"value","type":"uint256"}],"name":"Transfer","type":"event"}]"#;
    
    println!("🏎️ Starting Multi-Chain Benchmark (200 blocks per chain)...");
    
    for (id, url, addr_str) in chains {
        let provider = Arc::new(MultiNodeProvider::new(vec![Url::parse(url)?]));
        let head = provider.get_block_number().await?;
        let start = head - 200;
        let addr = addr_str.parse()?;

        let router = EventRouter::new();
        router.register_abi(addr_str.to_string(), abi)?;
        
        let fetcher = LogFetcher::new(hexvester::rpc::ResilientService::new(provider), 5, 1000);

        let start_time = Instant::now();
        let logs = fetcher.fetch_logs(start, head, vec![], Some(addr)).await?;
        let fetch_duration = start_time.elapsed();
        
        let decode_start = Instant::now();
        let _ = router.route_logs_parallel(logs.clone());
        let decode_duration = decode_start.elapsed();

        println!("📍 Chain {}:", id);
        println!("  - Logs: {}", logs.len());
        println!("  - Throughput: {:.2} blocks/sec", 200.0 / fetch_duration.as_secs_f64());
        println!("  - Decode Rate: {:.2} logs/sec", logs.len() as f64 / decode_duration.as_secs_f64());
    }

    Ok(())
}
