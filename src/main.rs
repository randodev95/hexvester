use hexvester::rpc::{RpcRegistry, MultiNodeProvider, ResilientService};
use hexvester::ingestion::{LogFetcher, IndexerDaemon};
use hexvester::storage::{Batcher, EventData};
use hexvester::config::{ConfigDb, TargetEntry};
use std::sync::Arc;
use tokio::sync::mpsc;
use clap::{Parser, Subcommand};
use alloy::primitives::Address;
use hexvester::decode::EventRouter;
use std::str::FromStr;

#[derive(Parser)]
#[command(name = "hexvester")]
#[command(about = "High-performance Ethereum event indexer", long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Starts the indexing server
    Start {
        #[arg(short, long)]
        detach: bool,
    },
    /// Stops the indexing server
    Stop,
    /// Shows current sync status
    Status,
    /// Adds a new address to track
    Add {
        address: String,
        #[arg(short, long, default_value_t = 1)]
        chain: u64,
        #[arg(short, long, default_value_t = 0)]
        start: u64,
        #[arg(short, long)]
        abi: Option<String>,
    },
    /// Removes a tracked address
    Remove {
        address: String,
    },
    /// Lists all tracked addresses
    List,
    /// Performs a health check
    Health,
    /// Triggers a manual sync
    Sync {
        address: String,
        #[arg(short, long, default_value_t = 1)]
        chain: u64,
        start: u64,
        end: u64,
    },
    #[command(about = "Tail the service logs")]
    Logs {
        #[arg(short, long, default_value_t = 100)]
        lines: usize,
        #[arg(short, long, default_value_t = false)]
        follow: bool,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let db_path = hexvester::paths::get_db_path();
    let db = Arc::new(ConfigDb::new(&db_path)?);

    match cli.command {
        Commands::Start { detach } => {
            let pid_path = hexvester::paths::get_pid_path();
            if pid_path.exists() {
                println!("⚠️ hexvester is already running (or {} exists).", pid_path.display());
                return Ok(());
            }

            if detach {
                println!("🚀 Starting hexvester in background...");
            }

            std::fs::write(&pid_path, std::process::id().to_string())?;
            println!("Initializing Hexvester Headless Server...");
            
            hexvester::otel::init_otel(Some(hexvester::paths::get_log_path()));
            tracing::info!("Hexvester server starting...");
            
            let router = Arc::new(EventRouter::new());
            let (tx, rx) = mpsc::channel::<hexvester::types::IngestedData>(1000);
            let (commit_tx, commit_rx) = mpsc::channel(1000);
            let chain_tips = Arc::new(dashmap::DashMap::new());

            let batcher = Batcher::new(hexvester::paths::get_data_dir(), rx, commit_tx, db.clone());
            
            let tips_clone = chain_tips.clone();
            tokio::spawn(async move {
                if let Err(e) = batcher.run(tips_clone).await {
                    eprintln!("Batcher failed: {}", e);
                }
            });

            let mut daemon = IndexerDaemon::new(db.clone(), router, tx, commit_rx, chain_tips);
            
            // Handle Ctrl+C
            let _ = tokio::spawn(async move {
                tokio::signal::ctrl_c().await.unwrap();
                println!("\nGracefully shutting down...");
                let _ = std::fs::remove_file(pid_path);
                std::process::exit(0);
            });

            daemon.run().await?;
        }
        Commands::Stop => {
            let pid_path = hexvester::paths::get_pid_path();
            if let Ok(pid_str) = std::fs::read_to_string(&pid_path) {
                let pid = pid_str.trim().parse::<i32>()?;
                println!("🛑 Stopping hexvester (PID: {})...", pid);
                unsafe { libc::kill(pid, libc::SIGTERM); }
                let _ = std::fs::remove_file(&pid_path);
            } else {
                println!("⚠️ No running service found ({} missing).", pid_path.display());
            }
        }
        Commands::Status => {
            let addresses = db.get_addresses()?;
            println!("{:<42} | {:<8} | {:<15} | {:<10}", "Address", "Chain", "Last Synced", "Status");
            println!("{:-<42}-|-{:-<8}-|-{:-<15}-|-{:-<10}", "", "", "", "");
            for addr in addresses {
                println!("{:<42} | {:<8} | {:<15} | {:<10}", 
                    addr.address, 
                    addr.chain_id, 
                    addr.last_synced_block,
                    "Tracking"
                );
            }
        }
        Commands::Add { address, chain, start, abi } => {
            let addr = Address::from_str(&address)?;
            let abi_json = if let Some(path) = abi {
                Some(std::fs::read_to_string(path)?)
            } else {
                None
            };
            
            let entry = TargetEntry {
                address: addr,
                chain_id: chain,
                target_type: "contract".to_string(),
                start_block: start,
            };
            
            db.add_address(&entry, abi_json)?;
            println!("✅ Registered {} on Chain {}. The server will pick this up automatically.", address, chain);
        }
        Commands::Remove { address } => {
            db.remove_address(&address)?;
            println!("❌ Removed address: {}", address);
        }
        Commands::List => {
            let addresses = db.get_addresses()?;
            println!("{:<42} | {:<8} | {:<12} | {:<12}", "Address", "Chain", "Start", "Synced");
            println!("{:-<42}-|-{:-<8}-|-{:-<12}-|-{:-<12}", "", "", "", "");
            for addr in addresses {
                println!("{:<42} | {:<8} | {:<12} | {:<12}", addr.address, addr.chain_id, addr.start_block, addr.last_synced_block);
            }
        }
        Commands::Sync { address, chain, start, end } => {
            let addr = Address::from_str(&address)?;
            println!("Triggering manual backfill for {} on Chain {} [{} - {}]", address, chain, start, end);
            
            let rpcs = RpcRegistry::update_and_get_rpcs(&db, chain).await?;
            let provider = Arc::new(MultiNodeProvider::new(rpcs));
            let service = ResilientService::new(provider);
            let fetcher = LogFetcher::new(service, 10, 1000);
            
            let logs = fetcher.fetch_logs(start, end, vec![], Some(addr)).await?;
            println!("Fetched {} logs. Saving to Parquet...", logs.len());
            
            let (tx, rx) = mpsc::channel::<hexvester::types::IngestedData>(1000);
            let (commit_tx, _commit_rx) = mpsc::channel(1000);
            let chain_tips = Arc::new(dashmap::DashMap::new());
            // For manual sync, we set the tip to high so it finalizes immediately
            chain_tips.insert(chain, end + 100); 

            let batcher = Batcher::new(hexvester::paths::get_data_dir(), rx, commit_tx, db.clone());
            
            for log in logs {
                tx.send(hexvester::types::IngestedData::Event(EventData {
                    chain_id: chain,
                    address: addr,
                    from: "Manual".to_string(),
                    to: format!("{:?}", log.address()),
                    value: [0u8; 32],
                    block_number: log.block_number.unwrap_or_default(),
                    abi_hash: String::new(),
                })).await?;
            }
            drop(tx);
            batcher.run(chain_tips).await?;
            println!("Manual sync completed.");
        }
        Commands::Health => {
            println!("Running Health Check...");
            hexvester::storage::run_health_check(hexvester::paths::get_data_dir()).await?;
        }
        Commands::Logs { lines, follow } => {
            let log_path = hexvester::paths::get_log_path();
            if !log_path.exists() {
                println!("⚠️ No log file found at {}. Is the server running?", log_path.display());
                return Ok(());
            }

            let mut args = vec![
                "-n".to_string(),
                lines.to_string(),
            ];
            if follow {
                args.push("-f".to_string());
            }
            args.push(log_path.to_string_lossy().to_string());

            println!("📖 Tailing logs (Ctrl+C to stop)...");
            std::process::Command::new("tail")
                .args(args)
                .spawn()?
                .wait()?;
        }
    }

    Ok(())
}
