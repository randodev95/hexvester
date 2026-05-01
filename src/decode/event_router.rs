use alloy::json_abi::JsonAbi;
use alloy::dyn_abi::{EventExt, JsonAbiExt};
use anyhow::{Result, anyhow};
use alloy::rpc::types::eth::Log as RpcLog;
use rayon::prelude::*;
use serde::{Serialize, Deserialize};
use dashmap::DashMap;
use std::sync::Arc;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct DecodedEvent {
    pub name: String,
    pub params: Vec<(String, String)>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct DecodedCall {
    pub name: String,
    pub params: Vec<(String, String)>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProcessedEvent {
    pub event: DecodedEvent,
    pub block_number: u64,
    pub transaction_hash: String,
    pub address: String,
}

pub struct EventRouter {
    abi_registry: Arc<DashMap<String, JsonAbi>>,
}

impl EventRouter {
    pub fn new() -> Self {
        Self {
            abi_registry: Arc::new(DashMap::new()),
        }
    }

    pub fn register_abi(&self, address: String, abi_json: &str) -> Result<()> {
        let abi: JsonAbi = serde_json::from_str(abi_json)?;
        self.abi_registry.insert(address, abi);
        Ok(())
    }

    pub fn route_logs_parallel(&self, logs: Vec<RpcLog>) -> Vec<Result<ProcessedEvent>> {
        logs.into_par_iter().map(|log| {
            let block_number = log.block_number.unwrap_or_default();
            let tx_hash = log.transaction_hash.map(|h| h.to_string()).unwrap_or_default();
            let address = log.address().to_string();
            
            let event = self.route_log(&log)?;
            
            Ok(ProcessedEvent {
                event,
                block_number,
                transaction_hash: tx_hash,
                address,
            })
        }).collect()
    }

    pub fn route_call(&self, address: &str, input: &[u8]) -> Result<DecodedCall> {
        if input.len() < 4 {
            return Err(anyhow!("Input too short for function selector"));
        }

        let abi = self.abi_registry.get(address)
            .ok_or_else(|| anyhow!("No ABI registered for {}", address))?;
        
        let selector = &input[0..4];
        
        for func in abi.functions() {
            if func.selector() == selector {
                let decoded = func.abi_decode_input(&input[4..], true)?;
                let mut params = Vec::new();
                
                for (i, param) in decoded.iter().enumerate() {
                    let name = func.inputs.get(i).map(|n| n.name.clone()).unwrap_or_else(|| format!("param{}", i));
                    params.push((name, format!("{:?}", param)));
                }

                return Ok(DecodedCall {
                    name: func.name.clone(),
                    params,
                });
            }
        }
        
        Err(anyhow!("No matching function signature in ABI for selector {:?}", selector))
    }

    pub fn route_log(&self, log: &RpcLog) -> Result<DecodedEvent> {
        let address = log.address().to_string();
        let abi = self.abi_registry.get(&address)
            .ok_or_else(|| anyhow!("No ABI registered for {}", address))?;
        
        let topic0 = log.topics().first().ok_or_else(|| anyhow!("No topics"))?;
        
        for event in abi.events() {
            if event.selector() == *topic0 {
                // Decode both indexed and non-indexed data
                let decoded = event.decode_log(&log.inner, true)?;
                
                // Combine indexed and body parameters in order
                let mut params = Vec::new();
                let mut indexed_idx = 0;
                let mut body_idx = 0;

                for input in &event.inputs {
                    if input.indexed {
                        if let Some(val) = decoded.indexed.get(indexed_idx) {
                            params.push((input.name.clone(), format!("{:?}", val)));
                        }
                        indexed_idx += 1;
                    } else {
                        if let Some(val) = decoded.body.get(body_idx) {
                            params.push((input.name.clone(), format!("{:?}", val)));
                        }
                        body_idx += 1;
                    }
                }

                return Ok(DecodedEvent {
                    name: event.name.clone(),
                    params,
                });
            }
        }
        
        Err(anyhow!("No matching event signature in ABI for topic {}", topic0))
    }
}
