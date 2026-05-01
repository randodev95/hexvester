use alloy::primitives::Address;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockHeight(pub u64);

impl fmt::Display for BlockHeight {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChainId(pub u64);

impl fmt::Display for ChainId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TransactionData {
    pub chain_id: u64,
    pub hash: String,
    pub from: String,
    pub to: Option<String>,
    pub value: [u8; 32],
    pub block_number: u64,
    pub gas_used: u64,
    pub input: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CallData {
    pub chain_id: u64,
    pub hash: String,
    pub from: String,
    pub to: String,
    pub function_name: String,
    pub params_json: String,
    pub block_number: u64,
}

#[derive(Debug, Clone)]
pub enum IngestedData {
    Event(crate::storage::EventData),
    Transaction(TransactionData),
    Call(CallData),
}

pub struct CommitSignal {
    pub chain_id: ChainId,
    pub address: Address,
    pub block_height: BlockHeight,
}
