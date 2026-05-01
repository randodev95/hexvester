# Hexvester 🌌

**Hexvester** is a high-performance, headless Ethereum event indexer and background service built in Rust. It transforms raw blockchain logs into query-ready Apache Parquet files with persistent sync state and multi-chain support.

## 🚀 Key Features

- **Headless Background Service**: Runs as a daemon to constantly track and backfill addresses.
- **Multi-Chain Architecture**: Spawns independent managers for different chains (Ethereum, Polygon, Arbitrum, etc.) within a single process.
- **Persistent Sync State**: Automatically resumes from the last synced block after restarts (stored in SQLite).
- **Standardized Storage**: All state and data are stored centrally in `~/.hexvester/`.
- **Dynamic Address Management**: Add or remove addresses for tracking in real-time via CLI.
- **Ultra-Performance Pipeline**: Parallel log fetching with AIMD congestion control and multi-threaded decoding.
- **High-Density Storage**: Events are saved as optimized Parquet files for high-speed analysis with tools like DuckDB or Apache Arrow.

## 🛠 Installation

To install the Hexvester CLI globally on your system:

```bash
# Clone the repository
git clone https://github.com/user/hexvester.git
cd hexvester

# Install via Cargo
cargo install --path .
```

After installation, the `hexvester` command will be available globally.

## 📋 CLI Quick Start

### 1. Start the Background Service
Initialize and start the indexer daemon:
```bash
hexvester start
```

### 2. Register an Address for Tracking
Add a contract (e.g., USDC) to start indexing events from a specific block:
```bash
hexvester add 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48 --chain 1 --start 19000000
```

### 3. Monitor Progress
Check the real-time sync status of all tracked addresses:
```bash
hexvester status
```

### 4. Stop the Service
Gracefully shut down the background indexer:
```bash
hexvester stop
```

## 📂 Data & Configuration

Hexvester manages its own state in your home directory:
- **`~/.hexvester/hexvester.db`**: SQLite database for sync checkpoints and RPC registry.
- **`~/.hexvester/data/`**: Output directory for generated Parquet files.
- **`~/.hexvester/hexvester.pid`**: Process ID file for the running service.

## 🧪 Testing & Validation

Hexvester includes a robust testing suite that uses real network data.

### Running End-to-End Tests
To verify that the indexer can correctly communicate with real RPCs and write Parquet files:
```bash
cargo test --test e2e_sync -- --nocapture
```

### Multi-Chain Testing
To verify simultaneous indexing across Ethereum, Polygon, and Arbitrum:
```bash
cargo test --test multi_chain_sync -- --nocapture
```

## 📝 Persistence Details

All state is stored in `~/.hexvester/`.
- If the server crashes or the machine restarts, simply run `hexvester start` again.
- Hexvester will read the last checkpoints from `hexvester.db` and continue where it left off.
- There is no need to re-register addresses.

## 📚 Advanced Commands

- `hexvester list`: List all registered addresses and their sync status.
- `hexvester remove <ADDRESS>`: Stop tracking an address and remove its metadata.
- `hexvester sync <ADDRESS> --chain <ID> --start <BLOCK> --end <BLOCK>`: Trigger a manual one-off backfill to Parquet.
- `hexvester health`: Verify the integrity of the stored Parquet files.

## ⚖️ License

MIT License. See [LICENSE](LICENSE) for details.
