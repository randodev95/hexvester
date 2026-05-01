use std::task::{Context, Poll};
use std::pin::Pin;
use tower::Service;
use futures::Future;
use anyhow::{Result, anyhow};
use crate::rpc::MultiNodeProvider;
use std::sync::Arc;
use serde_json::Value;

#[derive(Clone)]
pub struct ResilientService {
    provider: Arc<MultiNodeProvider>,
    client: reqwest::Client,
}

impl ResilientService {
    pub fn new(provider: Arc<MultiNodeProvider>) -> Self {
        Self {
            provider,
            client: reqwest::Client::new(),
        }
    }
}

impl Service<Value> for ResilientService {
    type Response = Value;
    type Error = anyhow::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Value) -> Self::Future {
        let provider = self.provider.clone();
        let client = self.client.clone();
        
        Box::pin(async move {
            let url = provider.get_healthy_node()
                .ok_or_else(|| anyhow!("No healthy nodes available"))?;
            
            let now = std::time::Instant::now();
            let res = client.post(url.clone())
                .json(&req)
                .send()
                .await;
            let latency = now.elapsed();
                
            match res {
                Ok(resp) if resp.status().is_success() => {
                    let json = resp.json().await?;
                    provider.report_success(&url, latency);
                    Ok(json)
                }
                _ => {
                    provider.report_failure(&url);
                    Err(anyhow!("RPC request failed for {}", url))
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use url::Url;

    #[tokio::test]
    async fn test_resilient_service_failover() {
        // Use a non-existent port to simulate failure without mocking
        let url = Url::parse("http://127.0.0.1:1").unwrap();
        let provider = Arc::new(MultiNodeProvider::new(vec![url.clone()]));
        let mut service = ResilientService::new(provider.clone());
        
        let req = serde_json::json!({"jsonrpc": "2.0", "method": "eth_blockNumber", "params": [], "id": 1});
        
        // Fail 3 times to trigger ban (threshold = 3)
        for _ in 0..3 {
            let _ = service.call(req.clone()).await;
        }
        assert_eq!(provider.get_healthy_node(), None);
    }
}
