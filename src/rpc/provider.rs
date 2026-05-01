use std::sync::Arc;
use dashmap::DashMap;
use url::Url;
use std::time::{Instant, Duration};

#[derive(Debug, Clone)]
pub struct HealthState {
    pub error_count: u32,
    pub last_failure: Option<Instant>,
    pub average_latency: Duration,
    pub last_probe: Option<Instant>,
}

pub struct MultiNodeProvider {
    nodes: Arc<DashMap<Url, HealthState>>,
    fail_threshold: u32,
    ban_duration: Duration,
}

impl MultiNodeProvider {
    pub fn new(urls: Vec<Url>) -> Self {
        let nodes = DashMap::new();
        for url in urls {
            nodes.insert(url, HealthState { 
                error_count: 0, 
                last_failure: None,
                average_latency: Duration::from_millis(100),
                last_probe: None,
            });
        }
        let provider = Self {
            nodes: Arc::new(nodes),
            fail_threshold: 3,
            ban_duration: Duration::from_secs(60),
        };

        provider.spawn_scout();
        provider
    }

    fn spawn_scout(&self) {
        let nodes = self.nodes.clone();
        let client = reqwest::Client::new();
        
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(30));
            loop {
                interval.tick().await;
                
                // Find a node that needs probing (failed nodes)
                let target = nodes.iter()
                    .filter(|r| r.value().error_count >= 1)
                    .map(|r| r.key().clone())
                    .next();

                if let Some(url) = target {
                    tracing::debug!("📡 Scouting node: {}", url);
                    let now = Instant::now();
                    let res = client.post(url.clone())
                        .json(&serde_json::json!({"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":999}))
                        .send().await;

                    if let Ok(resp) = res {
                        if resp.status().is_success() {
                            if let Some(mut state) = nodes.get_mut(&url) {
                                state.error_count = 0;
                                state.last_failure = None;
                                state.average_latency = now.elapsed();
                                tracing::info!("✅ Scout recovered node: {}", url);
                            }
                        }
                    }
                }
            }
        });
    }

    pub fn get_healthy_node(&self) -> Option<Url> {
        let mut healthy_nodes: Vec<_> = self.nodes.iter()
            .filter(|r| {
                let state = r.value();
                if let Some(last) = state.last_failure {
                    if last.elapsed() < self.ban_duration && state.error_count >= self.fail_threshold {
                        return false;
                    }
                }
                true
            })
            .map(|r| (r.key().clone(), r.value().average_latency))
            .collect();

        // Sort by latency (lowest first)
        healthy_nodes.sort_by_key(|(_, latency)| *latency);
        
        healthy_nodes.first().map(|(url, _)| url.clone())
    }

    pub fn report_failure(&self, url: &Url) {
        if let Some(mut state) = self.nodes.get_mut(url) {
            state.error_count += 1;
            state.last_failure = Some(Instant::now());
            // Penalize latency on failure to push it down the list
            state.average_latency = state.average_latency.saturating_mul(2);
        }
    }

    pub fn report_success(&self, url: &Url, latency: Duration) {
        if let Some(mut state) = self.nodes.get_mut(url) {
            state.error_count = 0;
            state.last_failure = None;
            
            // Exponential moving average for latency tracking
            // new_avg = old_avg * 0.9 + current_latency * 0.1
            let old_micros = state.average_latency.as_micros() as f64;
            let current_micros = latency.as_micros() as f64;
            let new_micros = (old_micros * 0.9) + (current_micros * 0.1);
            state.average_latency = Duration::from_micros(new_micros as u64);
        }
    }

    pub async fn get_block_number(&self) -> anyhow::Result<u64> {
        let node = self.get_healthy_node().ok_or_else(|| anyhow::anyhow!("No healthy nodes available"))?;
        let client = reqwest::Client::new();
        let res = client.post(node.clone())
            .json(&serde_json::json!({"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}))
            .send().await?.json::<serde_json::Value>().await?;
        
        let hex = res["result"].as_str().ok_or_else(|| anyhow::anyhow!("Invalid RPC response"))?;
        let block = u64::from_str_radix(hex.trim_start_matches("0x"), 16)?;
        Ok(block)
    }

    pub async fn get_block_by_number(&self, number: alloy::rpc::types::eth::BlockNumberOrTag, full: bool) -> anyhow::Result<Option<alloy::rpc::types::eth::Block>> {
        let node = self.get_healthy_node().ok_or_else(|| anyhow::anyhow!("No healthy nodes available"))?;
        let client = reqwest::Client::new();
        
        let method = "eth_getBlockByNumber";
        let params = vec![serde_json::to_value(number)?, serde_json::to_value(full)?];
        
        let res = client.post(node.clone())
            .json(&serde_json::json!({"jsonrpc":"2.0","method":method,"params":params,"id":1}))
            .send().await?.json::<serde_json::Value>().await?;
        
        if let Some(err) = res.get("error") {
            return Err(anyhow::anyhow!("RPC Error: {}", err));
        }

        let block = serde_json::from_value(res["result"].clone())?;
        Ok(block)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_node_penalization() {
        let url = Url::parse("http://localhost:8545").unwrap();
        let provider = MultiNodeProvider::new(vec![url.clone()]);
        
        // Fail 3 times
        for _ in 0..3 {
            provider.report_failure(&url);
        }
        
        assert!(provider.get_healthy_node().is_none());
    }
}
