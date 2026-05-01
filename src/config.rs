use rusqlite::{params, Connection, Result};
use alloy::primitives::Address;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use std::sync::{Arc, Mutex};

#[derive(Debug, Deserialize, Serialize)]
pub struct TargetEntry {
    pub address: Address,
    pub chain_id: u64,
    pub target_type: String, 
    pub start_block: u64,
}

#[derive(Debug, Clone)]
pub struct TrackedAddress {
    pub address: Address,
    pub chain_id: u64,
    pub abi_type: String,
    pub start_block: u64,
    pub last_synced_block: u64,
    pub abi_json: Option<String>,
    pub abi_hash: Option<String>,
}

#[derive(Clone)]
pub struct ConfigDb {
    conn: Arc<Mutex<Connection>>,
}

impl ConfigDb {
    pub fn new(path: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute(
            "CREATE TABLE IF NOT EXISTS tracked_addresses (
                address TEXT,
                chain_id INTEGER,
                abi_type TEXT,
                start_block INTEGER,
                last_synced_block INTEGER,
                abi_json TEXT,
                abi_hash TEXT,
                PRIMARY KEY (address, chain_id)
            )",
            [],
        )?;
        conn.execute(
            "CREATE TABLE IF NOT EXISTS rpc_nodes (
                chain_id INTEGER NOT NULL,
                url TEXT PRIMARY KEY,
                tracking TEXT NOT NULL,
                is_wss INTEGER NOT NULL
            )",
            [],
        )?;
        conn.execute(
            "CREATE TABLE IF NOT EXISTS hot_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chain_id INTEGER,
                address TEXT,
                event_name TEXT,
                target_address TEXT,
                value BLOB,
                block_number INTEGER
            )",
            [],
        )?;

        Ok(Self { conn: Arc::new(Mutex::new(conn)) })
    }

    pub fn insert_hot_events(&self, events: &[crate::storage::EventData]) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO hot_events (chain_id, address, event_name, target_address, value, block_number) 
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)"
            )?;
            for e in events {
                stmt.execute(rusqlite::params![
                    e.chain_id,
                    e.address.to_string(),
                    e.from,
                    e.to,
                    e.value.as_slice(),
                    e.block_number
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn get_finalized_events(&self, chain_id: u64, max_block: u64) -> Result<Vec<crate::storage::EventData>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT chain_id, address, event_name, target_address, value, block_number 
             FROM hot_events 
             WHERE chain_id = ?1 AND block_number <= ?2 
             ORDER BY block_number ASC"
        )?;
        
        let rows = stmt.query_map(rusqlite::params![chain_id, max_block], |row| {
            let addr_str: String = row.get(1)?;
            let value_blob: Vec<u8> = row.get(4)?;
            let mut value = [0u8; 32];
            value.copy_from_slice(&value_blob);

            Ok(crate::storage::EventData {
                chain_id: row.get(0)?,
                address: alloy::primitives::Address::from_str(&addr_str).unwrap(),
                from: row.get(2)?,
                to: row.get(3)?,
                value,
                block_number: row.get(5)?,
                abi_hash: row.get(6).unwrap_or_default(),
            })
        })?;

        let mut events = Vec::new();
        for r in rows {
            events.push(r?);
        }
        Ok(events)
    }

    pub fn delete_hot_events(&self, chain_id: u64, max_block: u64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM hot_events WHERE chain_id = ?1 AND block_number <= ?2",
            rusqlite::params![chain_id, max_block]
        )?;
        Ok(())
    }

    pub fn add_rpcs_batch(&self, chain_id: u64, nodes: Vec<crate::rpc::registry::RpcNode>) -> anyhow::Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        for node in nodes {
            let is_wss = node.url.starts_with("wss://") || node.url.starts_with("ws://");
            tx.execute(
                "INSERT OR REPLACE INTO rpc_nodes (chain_id, url, tracking, is_wss) VALUES (?1, ?2, ?3, ?4)",
                params![chain_id, node.url, node.tracking, if is_wss { 1 } else { 0 }],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn get_rpcs(&self, chain_id: u64, is_wss: bool) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT url FROM rpc_nodes WHERE chain_id = ?1 AND tracking = 'none' AND is_wss = ?2")?;
        let rows = stmt.query_map(params![chain_id, if is_wss { 1 } else { 0 }], |row| row.get(0))?;
        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }
        Ok(results)
    }

    pub fn add_address(&self, entry: &TargetEntry, abi_json: Option<String>) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO tracked_addresses (address, chain_id, abi_type, start_block, last_synced_block, abi_json) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![entry.address.to_string(), entry.chain_id, entry.target_type, entry.start_block, entry.start_block, abi_json],
        )?;
        Ok(())
    }

    pub fn update_checkpoint(&self, address: Address, chain_id: u64, block: u64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE tracked_addresses SET last_synced_block = ?1 WHERE address = ?2 AND chain_id = ?3",
            params![block, address.to_string(), chain_id],
        )?;
        Ok(())
    }

    pub fn get_addresses(&self) -> Result<Vec<TrackedAddress>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT address, chain_id, abi_type, start_block, last_synced_block, abi_json, abi_hash FROM tracked_addresses")?;
        let rows = stmt.query_map([], |row| {
            let addr_str: String = row.get(0)?;
            let address = Address::from_str(&addr_str)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            Ok(TrackedAddress {
                address,
                chain_id: row.get(1)?,
                abi_type: row.get(2)?,
                start_block: row.get(3)?,
                last_synced_block: row.get(4)?,
                abi_json: row.get(5)?,
                abi_hash: row.get(6)?,
            })
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }
        Ok(results)
    }

    pub fn remove_address(&self, address: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM tracked_addresses WHERE address = ?1",
            params![address],
        )?;
        Ok(())
    }
}
