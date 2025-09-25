# LOB-Capture: A High-Frequency Limit Order Book Toolkit

[![Build Status](https://img.shields.io/badge/build-passing-brightgreen)](https://github.com/YourUsername/lob-demo)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

LOB-Capture is a Python toolkit for capturing, validating, and processing high/mid-frequency limit order book (LOB) data from Binance exchange.
The most granular timeframe is currently 1s but it can handle less than that. It can easily be extended to include other exchanges and granularities.
It provides a simple, high-level API to reconstruct order book states and derive advanced market features for quantitative analysis.

## Features

- **High-Speed Data Capture**: Asynchronously captures Level 2 depth updates and trade data from Binance Spot and Futures markets to compressed files.
- **Robust Validation**: Includes a validator to replay captured data, ensuring data integrity by checking for update gaps and crossed books. Also includes latency stats.
- **Advanced Bar Construction**: Processes raw event data into time-based bars with a rich set of features, including:
    - Mid-price and Spread OHLC
    - Order Flow Imbalance (OFI) calculated from total book changes
    - Buyer vs. Seller initiated Trade Imbalance
    - Customizable Bucketed Depth for analyzing liquidity distribution

## How It Works

This toolkit uses a multi-stage process to ensure data is clean, synchronized, and accurately reflects the state of the limit order book.

### 1. Data Capture

The capture process runs asynchronously to handle high-throughput data streams efficiently.
- **Initial Snapshot**: Upon starting, the script fetches a full order book snapshot (up to 5000 levels) via a REST API call. This provides a complete baseline state of the book.
- **Live Streaming**: Simultaneously, it connects to the exchange's WebSocket streams for real-time depth updates and trades. These incoming live events are initially held in a temporary buffer.

### 2. Continuity and Validation

Ensuring the live data stream perfectly connects to the initial snapshot is critical. This is achieved through a process called "bracketing."
- **Bracketing**: The script scans the buffered live events to find the very first depth update whose sequence numbers (`U` and `u`) "bracket" the `lastUpdateId` of the REST snapshot. This confirms that no messages were missed between the snapshot and the start of the live stream. Once the bracket is found, the script flushes the buffer to the file and begins writing all subsequent live events directly.
- **Validation Metrics**: The `validator.py` script replays a completed capture file to ensure its integrity. It uses the `U`, `u` (for Spot) and `pu` (for Futures) sequence numbers to detect any gaps in the event stream (`gaps_detected`). It also checks for inconsistencies like a crossed book (`crossed_books`), where the best bid price is higher than the best ask price, and measures latency statistics (`latency_depth_ms_mean`).

### 3. The State Engine

The `state_engine.py` module is the core of the system, responsible for maintaining an accurate, in-memory model of the order book.
- **State Reconstruction**: The engine is initialized with the data from the REST snapshot. It then processes each subsequent depth update from the live stream, adding, changing, or removing liquidity at each price level to keep its internal model of the book perfectly synchronized with the exchange.
- **Feature Generation**: At any point (typically at the end of a time bar), the bar builder can query the state engine. The engine provides functions like `snapshot_buckets`, which calculates the distribution of liquidity across different price bands relative to the current mid-price, generating the `b0..bN` and `a0..aN` features.


## Installation

This package is intended for local development and use directly from its Git repository.

1.  **Clone the repository**:
    ```bash
    git clone [https://github.com/aigarspetresevics/lob-capture.git](https://github.com/aigarspetresevics/lob-capture.git)
    cd lob-capture
    ```

2.  **Create and activate an environment** (recommended):
    ```bash
    # Using conda
    conda create --name lobflow python=3.9
    conda activate lobflow

    # Or using venv
    python -m venv venv
    source venv/bin/activate
    ```

3.  **Install the package in editable mode**:
    This command installs the necessary dependencies and makes your `lobflow` package importable.
    ```bash
    pip install -e .
    ```

## Configuration

All settings are managed in the `config.yaml` file. Before running, you can edit this file to change:
- `symbols`: The list of trading symbols to capture (e.g., `["BTCUSDT", "ETHUSDT"]`).
- `raw_dir`: The directory where raw data files will be saved.
- `bars`: Default settings for bar construction.

## Usage Workflow

The intended workflow is to capture data, validate it, and then build bars for analysis. The following example demonstrates the full end-to-end process in a Python script or Jupyter Notebook.

```python
import asyncio
import pandas as pd
import pprint
from lobflow.config import load_settings
from lobflow.capturec import main_capture_loop
from lobflow.validator import validate_capture
from lobflow.state_engine import BucketConfig
from lobflow.bar_builder import latest_capture_path, load_clean_segment, build_spot_bars

# --- 1. Capture Data ---
# Load settings and run the capture for 90 seconds
print("--- Starting Data Capture ---")
settings = load_settings()
symbol = settings.symbols[0]
await main_capture_loop(symbol=symbol, seconds=90, market="futures")
print("--- Capture Finished ---\n")


# --- 2. Validate the Captured File ---
print("--- Validating File ---")
raw_data_dir = settings.capture.raw_dir
latest_file = latest_capture_path(symbol, raw_data_dir)
summary, _ = validate_capture(latest_file, use_pu=True) # use_pu for futures
print(f"Validation complete for {latest_file.name}")
print(f"Gaps detected: {summary['gaps_detected']}\n")


# --- 3. Build Bars ---
print("--- Building 1-Second Bars ---")
# Define a custom configuration for depth bucketing
bucket_config = BucketConfig(
    inner_usd=10.0,
    inner_count=5,
    include_overflow=True,
    overflow_usd=50.0,
    max_overflow_buckets=10
)

# Load the clean data segment
snapshot, events = load_clean_segment(latest_file)

# Build the bars DataFrame
df_bars = build_spot_bars(
    snapshot=snapshot,
    events=events,
    bucket_cfg=bucket_config,
    bar_seconds=1
)

print(f"Successfully built {len(df_bars)} bars.")
print("DataFrame shape:", df_bars.shape)
print("Bar Features Preview:")
print(df_bars.head())

# --- 4. Save the Result ---
output_dir = pathlib.Path("data/processed")
output_dir.mkdir(parents=True, exist_ok=True)
file_path = output_dir / f"bars_{symbol}_{pd.Timestamp.utcnow().strftime('%Y%m%d_%H%M%S')}.csv"
df_bars.to_csv(file_path)
print(f"\nDataFrame saved to: {file_path}")

```

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.
