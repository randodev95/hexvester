# How-to: Managing the Hexvester Indexing Service

Hexvester is designed to run as a persistent background service that automatically tracks blockchain events and saves them to high-performance Parquet files.

## 🛠 Prerequisites

- **Rust Toolchain**: `rustc` and `cargo` installed.
- **Stable Internet**: For RPC communication and initial node discovery.

## 🏗 Installation

Install the CLI globally:
```bash
cargo install --path .
```

## 🚀 Lifecycle Management

### 1. Starting the Service
Start the headless server to begin monitoring and backfilling:
```bash
hexvester start
```
The server will initialize its database in `~/.hexvester/` and begin background sync tasks for any registered addresses.

### 2. Registering Contracts
You can add addresses for tracking while the server is running. Hexvester will automatically pick them up and start a historical catch-up followed by live monitoring.

```bash
# Example: Index USDC Transfer events from block 19M
hexvester add 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48 --chain 1 --start 19000000
```

### 3. Monitoring Sync Status
To see how far the backfill has progressed:
```bash
hexvester status
```
This displays the `Last Synced` block for every address. This value is persisted, so if you restart the server, it will resume from exactly this block.

### 4. Graceful Shutdown
To stop all indexing tasks safely:
```bash
hexvester stop
```
This sends a termination signal to the background process and ensures the `PID` lock is removed.

## 📊 Accessing the Data

Data is saved as `.parquet` files in `~/.hexvester/data/`. These files are optimized for analytical queries.

### Querying with DuckDB
DuckDB is highly recommended for querying Hexvester data:
```bash
duckdb -c "SELECT * FROM '~/.hexvester/data/*.parquet' LIMIT 10"
```

### Querying with Python
```python
import pandas as pd
import glob
import os

# Load all collected events
path = os.path.expanduser("~/.hexvester/data/*.parquet")
all_files = glob.glob(path)
df = pd.concat((pd.read_parquet(f) for f in all_files))
print(df.describe())
```

## 🔧 Maintenance

### Health Checks
To verify that your Parquet files are valid and readable:
```bash
hexvester health
```

### Removing Addresses
To stop tracking an address and clear its metadata:
```bash
hexvester remove 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48
```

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
