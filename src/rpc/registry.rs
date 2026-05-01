use serde::{Deserialize, Serialize};
use url::Url;
use anyhow::Result;
use crate::config::ConfigDb;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct RpcNode {
    pub url: String,
    pub tracking: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ChainRpc {
    pub name: String,
    #[serde(rename = "chainId")]
    pub chain_id: u64,
    pub rpc: Vec<RpcNode>,
}

pub struct RpcRegistry;

impl RpcRegistry {
    pub async fn update_and_get_rpcs(db: &ConfigDb, chain_id: u64) -> Result<Vec<Url>> {
        let url = "https://chainlist.org/rpcs.json";
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()?;
        
        if let Ok(resp) = client.get(url).send().await {
            if let Ok(value) = resp.json::<serde_json::Value>().await {
                if let Some(chains) = value.as_array() {
                    for chain in chains {
                        let id = chain["chainId"].as_u64().unwrap_or_default();
                        if id == chain_id {
                            if let Some(rpcs) = chain["rpc"].as_array() {
                                let mut nodes = Vec::new();
                                for r in rpcs {
                                    if let Some(u) = r["url"].as_str() {
                                        nodes.push(RpcNode {
                                            url: u.to_string(),
                                            tracking: r["tracking"].as_str().unwrap_or("none").to_string(),
                                        });
                                    }
                                }
                                tracing::info!("Found {} RPCs for Chain {}", nodes.len(), chain_id);
                                db.add_rpcs_batch(chain_id, nodes)?;
                                break;
                            }
                        }
                    }
                }
            }
        }

        let urls = db.get_rpcs(chain_id, false)? // HTTP only
            .into_iter()
            .filter_map(|u| Url::parse(&u).ok())
            .collect();
            
        Ok(urls)
    }

    pub fn get_wss_rpcs(db: &ConfigDb, chain_id: u64) -> Result<Vec<Url>> {
        let urls = db.get_rpcs(chain_id, true)? // WSS only
            .into_iter()
            .filter_map(|u| Url::parse(&u).ok())
            .collect();
            
        Ok(urls)
    }
}
