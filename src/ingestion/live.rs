use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use futures::{StreamExt, SinkExt};
use anyhow::Result;
use url::Url;
use std::time::Duration;
use tokio::time::{interval, Instant};
use serde::{Deserialize, Serialize};
use crate::ingestion::LogFetcher;
use std::sync::Arc;

#[derive(Debug, Deserialize, Serialize)]
pub struct NewHead {
    pub number: String, // Hex string
    pub hash: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SubscriptionParams {
    pub result: NewHead,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SubscriptionMessage {
    pub params: SubscriptionParams,
}

pub struct LiveSubscriber {
    url: Url,
    fetcher: Arc<LogFetcher>,
    last_block: Option<u64>,
}

impl LiveSubscriber {
    pub fn new(url: Url, fetcher: Arc<LogFetcher>, initial_block: Option<u64>) -> Self {
        Self { 
            url, 
            fetcher,
            last_block: initial_block,
        }
    }

    pub async fn subscribe<F>(&mut self, mut callback: F) -> Result<()> 
    where F: FnMut(u64, String) + Send + 'static 
    {
        loop {
            let (mut ws_stream, _) = match connect_async(self.url.clone()).await {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("WS connect failed: {}. Retrying...", e);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };

            tracing::info!("WS connected to {}", self.url);

            let sub_req = r#"{"jsonrpc":"2.0","method":"eth_subscribe","params":["newHeads"],"id":1}"#;
            ws_stream.send(Message::Text(sub_req.into())).await?;

            let mut heartbeat = interval(Duration::from_secs(15));
            let mut last_seen = Instant::now();
            
            loop {
                tokio::select! {
                    _ = heartbeat.tick() => {
                        if let Err(e) = ws_stream.send(Message::Ping(vec![])).await {
                            eprintln!("Heartbeat failed: {}", e);
                            break;
                        }
                        
                        if last_seen.elapsed() > Duration::from_secs(30) {
                            eprintln!("WS Connection stale. Closing.");
                            break;
                        }
                    }
                    msg = ws_stream.next() => {
                        match msg {
                            Some(Ok(Message::Text(text))) => {
                                last_seen = Instant::now();
                                if let Ok(sub_msg) = serde_json::from_str::<SubscriptionMessage>(&text) {
                                    let block_hex = sub_msg.params.result.number.trim_start_matches("0x");
                                    if let Ok(current_block) = u64::from_str_radix(block_hex, 16) {
                                        if let Some(last) = self.last_block {
                                            if current_block > last + 1 {
                                                println!("Gap detected: {} -> {}. Triggering backfill.", last, current_block);
                                                let fetcher = self.fetcher.clone();
                                                tokio::spawn(async move {
                                                    if let Err(e) = fetcher.fetch_logs(last + 1, current_block - 1, vec![], None).await {
                                                        eprintln!("Backfill failed: {}", e);
                                                    }
                                                });
                                            }
                                        }
                                        self.last_block = Some(current_block);
                                        callback(current_block, text);
                                    }
                                }
                            }
                            Some(Ok(Message::Pong(_))) => {
                                last_seen = Instant::now();
                            }
                            Some(Ok(Message::Close(_))) | None => break,
                            _ => (),
                        }
                    }
                }
            }
            
            eprintln!("WS disconnected. Reconnecting...");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}
