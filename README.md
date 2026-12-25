# Trading System C++

[![C++20](https://img.shields.io/badge/C%2B%2B-20-blue.svg)](https://isocpp.org/)
[![CMake](https://img.shields.io/badge/CMake-3.16%2B-064F8C.svg)](https://cmake.org/)
[![Platform](https://img.shields.io/badge/platform-Linux-lightgrey.svg)](https://www.linux.org/)

A low-latency educational trading system implemented in C++20. This project simulates an exchange and a set of algorithmic trading clients using TCP for order traffic, UDP multicast for market data, lock-free in-process queues, preallocated memory pools, snapshot recovery, and microsecond-oriented system design.

> [!WARNING]
> This repository is a learning and experimentation project. It is not a production trading system and must not be used with real money or connected to an external market.

## Table of Contents

- [Overview](#overview)
- [Key Features](#key-features)
- [System Architecture](#system-architecture)
- [Request and Market-Data Flow](#request-and-market-data-flow)
- [Core Components](#core-components)
- [Matching Engine](#matching-engine)
- [Market Data and Recovery](#market-data-and-recovery)
- [Trading Strategies](#trading-strategies)
- [Low-Latency Design](#low-latency-design)
- [Build Targets](#build-targets)
- [Requirements](#requirements)
- [Building the Project](#building-the-project)
- [Running the Demo](#running-the-demo)
- [Running Components Manually](#running-components-manually)
- [Client Configuration](#client-configuration)
- [Running the Benchmark](#running-the-benchmark)
- [Logs and Diagnostics](#logs-and-diagnostics)
- [Project Structure](#project-structure)
- [Performance Considerations](#performance-considerations)
- [Limitations](#limitations)
- [Contributing](#contributing)
- [License](#license)

## Overview

The repository contains two logical applications:

1. **Exchange process (`exchange_main`)**

   Accepts client orders, sequences them, matches buy and sell orders, maintains exchange-side order books, and publishes client responses and market data.

2. **Trading process (`trading_main`)**

   Receives market data, reconstructs local order books, calculates features, manages positions and risk, runs a trading algorithm, and sends orders to the exchange.

Multiple trading processes can run concurrently. Each process receives a client ID and a trading configuration. The included scripts start two market-maker clients against one exchange process.

## Key Features

- C++20 implementation with strict compiler warnings
- Price-time-priority limit order matching
- Support for new and cancel orders
- Separate exchange and trading client processes
- TCP order gateway and order server
- Incremental UDP multicast market-data feed
- Periodic full-state UDP multicast snapshots
- Snapshot and incremental-stream packet-loss recovery
- Single-producer/single-consumer lock-free queues
- Preallocated memory pools and placement `new`
- Thread CPU-affinity support
- RDTSC-based cycle-count instrumentation
- Asynchronous file logging
- Market-maker and liquidity-taker strategies
- Random order-generation mode
- Position, volume, VWAP, realized PnL, and unrealized PnL tracking
- Pre-trade order-size, position-size, and loss checks
- Hash-table order-book benchmark
- Debug and release CMake builds

## System Architecture

```mermaid
flowchart LR
    subgraph Exchange
        OS[Order Server]
        FQ[FIFO Sequencer]
        ME[Matching Engine]
        OB[Exchange Order Books]
        MDP[Market Data Publisher]
        SS[Snapshot Synthesizer]

        OS -->|Receive timestamp| FQ
        FQ -->|Ordered requests| ME
        ME --> OB
        ME -->|Client responses| OS
        ME -->|Market updates| MDP
        MDP -->|Incremental stream| SS
    end

    subgraph Trading Client
        OG[Order Gateway]
        MDC[Market Data Consumer]
        TE[Trade Engine]
        MOB[Client Order Books]
        FE[Feature Engine]
        OM[Order Manager]
        RM[Risk Manager]
        PK[Position Keeper]
        Strategy[Market Maker / Liquidity Taker]

        OG --> TE
        MDC --> TE
        TE --> MOB
        MOB --> FE
        FE --> Strategy
        Strategy --> OM
        OM --> RM
        RM --> TE
        PK --> RM
        TE --> OG
    end

    OS <-->|TCP orders and responses| OG
    MDP -->|UDP multicast incremental updates| MDC
    SS -->|UDP multicast snapshots| MDC
```

### Exchange-side responsibilities

The exchange:

- Accepts multiple TCP order connections.
- Assigns and validates per-client sequence numbers.
- Converts receive-time data into an ordered request stream.
- Matches incoming orders against existing resting orders.
- Generates client acknowledgments and fill notifications.
- Generates market-data updates for visible order-book changes.
- Maintains a snapshot of its current order state.

### Trading-side responsibilities

The trading process:

- Tracks the same order-book state observed through market data.
- Calculates market features from the local order book.
- Runs market-making or liquidity-taking logic.
- Maintains one managed order on each side of each ticker.
- Checks pre-trade position, quantity, and loss limits.
- Tracks executions and updates PnL state.
- Detects and repairs multicast packet gaps.

## Request and Market-Data Flow

### Order flow

```mermaid
sequenceDiagram
    participant Strategy
    participant TradeEngine
    participant OrderGateway
    participant OrderServer
    participant MatchingEngine

    Strategy->>TradeEngine: Strategy decision
    TradeEngine->>OrderGateway: LFQueue new/cancel request
    OrderGateway->>OrderServer: TCP + sequence number
    OrderServer->>MatchingEngine: Time-sequenced LFQueue request
    MatchingEngine->>MatchingEngine: Match or cancel
    MatchingEngine-->>OrderServer: Client response
    OrderServer-->>OrderGateway: TCP response
    OrderGateway-->>TradeEngine: LFQueue response
    TradeEngine-->>Strategy: Update order/position state
```

The request path is:

1. A strategy uses the `OrderManager`.
2. `OrderManager` creates a `MEClientRequest`.
3. `TradeEngine` publishes it to `ClientRequestLFQueue`.
4. `OrderGateway` reads it and prepends an outgoing sequence number.
5. `OrderServer` validates the request and receive sequence.
6. `FIFOSequencer` collects requests across TCP connections.
7. Pending requests are sorted by software receive timestamp.
8. The `MatchingEngine` processes one request at a time.
9. Responses return over TCP to the originating client.
10. The gateway publishes responses back to `TradeEngine`.

### Market-data flow

```mermaid
sequenceDiagram
    participant MatchingEngine
    participant Publisher
    participant Incremental
    participant Consumer
    participant TradeEngine

    MatchingEngine->>Publisher: Market update LFQueue
    Publisher->>Incremental: Sequence + binary update
    Incremental-->>Consumer: UDP multicast
    Consumer->>Consumer: Validate sequence
    Consumer->>TradeEngine: Valid market update
    TradeEngine->>TradeEngine: Update local order book
```

The exchange publishes:

- A snapshot stream at `233.252.14.1:20000`
- An incremental stream at `233.252.14.3:20001`
- TCP orders and responses on port `12345`

All network addresses default to the local loopback interface (`lo`).

## Core Components

### Common library

| Component | Description |
|---|---|
| `LFQueue` | Fixed-size lock-free queue for a single producer and consumer |
| `MemPool` | Preallocated object pool using placement construction |
| `Logger` | Dedicated writer thread and queue-based log collection |
| `TCPSocket` | Non-blocking TCP socket wrapper |
| `TCPServer` | Non-blocking TCP listener and connection management |
| `McastSocket` | UDP multicast socket wrapper |
| `ThreadUtils` | Thread creation and CPU-affinity helpers |
| `TimeUtils` | Wall-clock and monotonic nanosecond helpers |
| `PerfUtils` | RDTSC cycle-count and latency macros |
| `Types` | Shared IDs, quantities, prices, risk, sides, and algorithms |

### Exchange modules

| Component | Description |
|---|---|
| `exchange_main` | Initializes and starts exchange services |
| `MatchingEngine` | Processes client requests and generates outputs |
| `MEOrderBook` | Exchange-side limit order book |
| `MEOrder` | Exchange resting order |
| `MEOrdersAtPrice` | Price-level and order-chain structure |
| `OrderServer` | Accepts orders and returns client responses |
| `FIFOSequencer` | Orders incoming requests by receive timestamp |
| `MarketDataPublisher` | Publishes incremental market updates |
| `SnapshotSynthesizer` | Maintains state and publishes full snapshots |

### Trading modules

| Component | Description |
|---|---|
| `trading_main` | Parses client configuration and starts trading components |
| `TradeEngine` | Central event loop for market data and responses |
| `MarketDataConsumer` | Receives multicast data and performs recovery |
| `OrderGateway` | Sends TCP orders and receives responses |
| `MarketOrderBook` | Trading-side view of the exchange order book |
| `FeatureEngine` | Computes strategy features |
| `OrderManager` | Sends and tracks managed orders |
| `RiskManager` | Applies pre-trade risk checks |
| `PositionKeeper` | Tracks position and PnL |
| `MarketMaker` | Passive market-making strategy |
| `LiquidityTaker` | Aggressive liquidity-taking strategy |

## Matching Engine

The exchange supports up to eight independently maintained ticker order books.

| Limit | Value |
|---|---:|
| Maximum tickers | 8 |
| Maximum clients | 256 |
| Maximum price levels | 256 |
| Maximum order IDs | 1,048,576 |
| Client request queue entries | 262,144 |
| Client response queue entries | 262,144 |
| Market-update queue entries | 262,144 |
| Pending FIFO requests | 1,024 |

### Order book structure

Each exchange order book has:

- A best bid pointer.
- A best ask pointer.
- Linked price levels.
- Linked orders at each price level.
- A client-ID/order-ID lookup table.
- Preallocated `MEOrder` objects.
- Preallocated `MEOrdersAtPrice` objects.

An in-process array-backed lookup is used by default. An alternative implementation backed by `std::unordered_map` is included for benchmarking.

### New order

When an order is received:

1. The matching engine assigns a market order ID.
2. It sends `ACCEPTED`.
3. It checks the opposite side for matching prices.
4. It fills the oldest eligible orders at the best available price.
5. It sends `FILLED` to the aggressive and passive clients.
6. It emits a `TRADE` market update.
7. It emits `MODIFY` or `CANCEL` updates for a partially or fully filled passive order.
8. If quantity remains, it inserts the order into the resting order book.
9. It emits an `ADD` market update.

### Cancel order

When a cancellation is received:

- A matching resting order generates `CANCELED`.
- The exchange removes the order and publishes `CANCEL`.
- An unknown or already inactive order generates `CANCEL_REJECTED`.

### Responses

`MEClientResponse` supports:

- `ACCEPTED`
- `CANCELED`
- `FILLED`
- `CANCEL_REJECTED`
- `INVALID`

### Market updates

`MEMarketUpdate` supports:

- `CLEAR`
- `ADD`
- `MODIFY`
- `CANCEL`
- `TRADE`
- `SNAPSHOT_START`
- `SNAPSHOT_END`

## Market Data and Recovery

### Incremental multicast

The market-data publisher assigns each incremental update a sequence number and sends a fixed-size sequence/update pair. Clients accept updates only in sequence.

The incremental stream is used for normal live order-book updates.

### Snapshot multicast

Every 60 seconds, `SnapshotSynthesizer` publishes:

1. `SNAPSHOT_START`
2. `CLEAR` for each ticker
3. Current resting orders
4. `SNAPSHOT_END`

The snapshot includes the latest incremental sequence number. This allows a trading client to determine where its recovery stream should continue.

### Packet-loss recovery

When a client detects an unexpected incremental sequence number:

1. It enters recovery mode.
2. It subscribes to the snapshot stream.
3. It queues snapshot and incremental messages.
4. It waits for a complete snapshot.
5. It verifies that every snapshot sequence number is present.
6. It selects incremental updates newer than the snapshot sequence.
7. It verifies that the incremental stream is gap-free.
8. It applies snapshot and incremental events to the local order book.

## Trading Strategies

### Market maker

The market-maker strategy receives order-book updates and:

1. Computes a quantity-weighted market price.
2. Compares the fair price with the current BBO.
3. Adjusts the desired bid and ask prices.
4. Moves an existing order instead of creating duplicates.
5. Cancels an order whose price differs from the desired price.
6. Sends a new order if the managed order is inactive.

The market-maker configuration supports an order clip, a fair-price threshold, and ticker-specific risk limits.

### Liquidity taker

The liquidity-taker strategy receives trade events and:

1. Reads the aggressive trade side.
2. Reads the opposing BBO quantity.
3. Computes an aggressive trade quantity ratio.
4. Compares the ratio with the configured threshold.
5. Sends an aggressive buy or sell request when the threshold is reached.

### Random strategy

The `RANDOM` strategy:

- Generates up to 10,000 random orders.
- Uses random ticker, side, price, and quantity values.
- Randomly selects an existing order to cancel.
- Stops after 60 seconds of exchange silence.
- Uses the same pre-trade risk and order-gateway infrastructure as the configured strategies.

## Low-Latency Design

The project demonstrates several low-latency systems techniques:

- Atomic, fixed-capacity lock-free queues
- Cache-line-aligned queue indices
- Release/acquire memory ordering
- No dynamic allocation in the queue storage after construction
- Placement `new` within preallocated memory pools
- Linked order chains avoiding hash lookup on the hot matching path
- Fixed-size packed binary network messages
- Non-blocking socket polling
- TCP `TCP_NODELAY`
- Software receive timestamps
- Optional thread CPU affinity
- Branch prediction hints through `LIKELY` and `UNLIKELY`
- RDTSC cycle-count measurements
- Dedicated asynchronous logging threads
- Snapshot separation from the live market-data hot path

`LFQueue` reserves one slot so it can distinguish empty and full states. It is designed for one producer and one consumer and is not a general multi-producer/multi-consumer queue.

## Build Targets

| Target | Description |
|---|---|
| `exchange_main` | Exchange executable |
| `trading_main` | Trading-client executable |
| `hash_benchmark` | Array versus `unordered_map` order-book benchmark |
| `libcommon` | Shared networking, queue, logging, and utility library |
| `libexchange` | Exchange matching, server, and market-data library |
| `libtrading` | Trading, strategy, risk, and position-management library |

The root CMake project uses C++20 and enables:

```text
-Wall
-Wextra
-Werror
-Wpedantic
```

## Requirements

- Linux
- C++20-compatible compiler
- CMake 3.16 or newer
- Ninja
- POSIX threads
- Loopback network interface
- Multicast support

The `g++` compiler is explicitly selected by the exchange, trading, and common CMake files.

The default scripts require multicast and loopback support:

- Interface: `lo`
- Snapshot: `233.252.14.1:20000`
- Incremental: `233.252.14.3:20001`
- Orders: `127.0.0.1:12345`

Containerized, WSL, or virtual-machine environments may require additional multicast configuration.

## Building the Project

Clone the repository and enter the project directory:

```bash
git clone https://github.com/the-good-boy/trading-system-cpp.git
cd trading-system-cpp
```

Build both debug and release configurations:

```bash
bash scripts/build.sh
```

The script creates:

```text
cmake-build-debug/
cmake-build-release/
```

### Manual release build

```bash
cmake \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_MAKE_PROGRAM=ninja \
  -G Ninja \
  -S . \
  -B cmake-build-release

cmake --build cmake-build-release --target all -j 4
```

### Manual debug build

```bash
cmake \
  -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_MAKE_PROGRAM=ninja \
  -G Ninja \
  -S . \
  -B cmake-build-debug

cmake --build cmake-build-debug --target all -j 4
```

## Running the Demo

Run the complete exchange-and-client demo:

```bash
bash scripts/run_exchange_and_clients.sh
```

The script:

1. Runs `scripts/build.sh`.
2. Starts `exchange_main`.
3. Waits 10 seconds for the exchange to initialize.
4. Runs `scripts/run_clients.sh`.
5. Starts two market-maker clients.
6. Waits for the clients to finish.
7. Sends `SIGINT` to the exchange process.

The exchange is stopped after approximately 15 seconds. The exchange and trading processes also install shutdown behavior that flushes their logs before exit.

## Running Components Manually

### Start the exchange

```bash
./cmake-build-release/exchange_main
```

Stop it with `Ctrl+C`.

### Start one trading client

```text
./cmake-build-release/trading_main \
  CLIENT_ID \
  ALGO_TYPE \
  [CLIP_1 THRESHOLD_1 MAX_ORDER_SIZE_1 MAX_POSITION_1 MAX_LOSS_1] \
  [CLIP_2 THRESHOLD_2 MAX_ORDER_SIZE_2 MAX_POSITION_2 MAX_LOSS_2] \
  ...
```

Example market-maker client:

```bash
./cmake-build-release/trading_main \
  1 MAKER \
  100 0.6 150 300 -100 \
  60 0.8 150 300 -100 \
  150 0.5 250 600 -100
```

Example random client:

```bash
./cmake-build-release/trading_main 1 RANDOM
```

Run one process per client ID.

## Client Configuration

Supported algorithm values:

- `MAKER`
- `TAKER`
- `RANDOM`
- `INVALID`

Each ticker configuration argument group is:

```text
CLIP THRESHOLD MAX_ORDER_SIZE MAX_POSITION MAX_LOSS
```

| Argument | Description |
|---|---|
| `CLIP` | Default order quantity for the managed order |
| `THRESHOLD` | Strategy feature threshold |
| `MAX_ORDER_SIZE` | Maximum quantity allowed by pre-trade risk |
| `MAX_POSITION` | Maximum absolute position allowed by pre-trade risk |
| `MAX_LOSS` | Loss threshold used by the risk check |

The ticker ID is assigned by argument position:

- The first group configures ticker 0.
- The second group configures ticker 1.
- Additional groups continue in sequence.

### Risk behavior

An order is rejected before submission when:

- Quantity exceeds `MAX_ORDER_SIZE`.
- The projected absolute position exceeds `MAX_POSITION`.
- Total PnL is below the configured loss threshold.

The risk check does not place orders at or beyond the configured limits.

## Running the Benchmark

Run:

```bash
./cmake-build-release/hash_benchmark
```

The benchmark:

- Generates deterministic pseudo-random orders.
- Adds and cancels 10,000 orders.
- Measures RDTSC cycles for array-backed and `unordered_map` implementations.
- Prints average cycles per operation.

Example:

```text
ARRAY HASHMAP 123 CLOCK CYCLES PER OPERATION.
UNORDERED-MAP HASHMAP 456 CLOCK CYCLES PER OPERATION.
```

RDTSC results vary with CPU model, turbo behavior, virtualization, system load, and build configuration. Use the result for relative local comparison rather than as a portable latency benchmark.

## Logs and Diagnostics

The system creates component-specific log files in the process working directory.

| Log file | Purpose |
|---|---|
| `exchange_main.log` | Exchange startup and shutdown |
| `exchange_matching_engine.log` | Matching decisions and engine latency |
| `exchange_order_server.log` | TCP order traffic and sequencing |
| `exchange_market_data_publisher.log` | Incremental publication |
| `exchange_snapshot_synthesizer.log` | Snapshot state and recovery data |
| `trading_main_<client>.log` | Trading client lifecycle |
| `trading_engine_<client>.log` | Features, responses, PnL, and strategy events |
| `trading_order_gateway_<client>.log` | TCP order/response traffic |
| `trading_market_data_consumer_<client>.log` | Snapshot and incremental market data |
| `hash_benchmark.log` | Benchmark details |

The logs can help diagnose:

- Packet gaps
- Snapshot synchronization
- Incorrect sequence numbers
- Cancel rejections
- Risk blocks
- Position and PnL changes
- Matching latency
- Socket send and receive activity

Build directories and `*.log` files are excluded through `.gitignore`.

## Project Structure

```text
.
├── benchmarks/
│   ├── CMakeLists.txt
│   └── hash_benchmark.cpp
├── common/
│   ├── CMakeLists.txt
│   ├── lf_queue.h
│   ├── mem_pool.h
│   ├── logging.h
│   ├── perf_utils.h
│   ├── thread_utils.h
│   ├── time_utils.h
│   ├── types.h
│   ├── tcp_socket.*
│   ├── tcp_server.*
│   └── mcast_socket.*
├── exchange/
│   ├── CMakeLists.txt
│   ├── exchange_main.cpp
│   ├── market_data/
│   ├── matcher/
│   └── order_server/
├── trading/
│   ├── CMakeLists.txt
│   ├── trading_main.cpp
│   ├── market_data/
│   ├── order_gw/
│   └── strategy/
├── scripts/
│   ├── build.sh
│   ├── no_clean_build.sh
│   ├── run_clients.sh
│   └── run_exchange_and_clients.sh
├── CMakeLists.txt
└── .gitignore
```

## Performance Considerations

To get a meaningful local benchmark:

```bash
./scripts/build.sh
taskset -c 2 ./cmake-build-release/exchange_main
taskset -c 3 ./cmake-build-release/trading_main 1 MAKER ...
```

CPU isolation and affinity should be validated for the host environment before interpreting results.

The project is designed to illustrate low-latency concepts, but real market-system performance also depends on:

- CPU topology
- NUMA allocation
- Interrupt distribution
- NIC configuration
- Kernel networking settings
- Compiler and optimization level
- Memory layout
- Multicast routing
- Logging volume
- Process scheduling
- Hardware timestamping

Asynchronous logging is separated from hot-path component threads but can still add significant I/O and memory traffic. Debug builds and extensive logging should not be used for performance measurements.

## Limitations

- Educational implementation rather than a production exchange
- Linux-specific networking and thread-affinity APIs
- RDTSC measurements are architecture-sensitive
- Fixed packed binary structures require matching sender and receiver layouts
- Snapshot recovery depends on multicast behavior and sequence validity
- No persistent journal or database
- No replay from disk
- No authentication or authorization
- No TLS or encrypted transport
- No external FIX or REST protocol
- No formal automated test suite
- No production-grade fault recovery
- No cross-network multicast guarantee
- No GUI or web interface
- No license file in the repository

The project should be treated as a systems-engineering learning implementation rather than a complete market-infrastructure platform.

## Contributing

Contributions are welcome. Useful areas include:

- Unit and integration tests
- CI builds for GCC and Clang
- Docker or dev-container support
- Portable Linux networking configuration
- Improved multicast recovery
- Persistent journal and replay
- Additional order types
- Additional matching and trading algorithms
- Benchmark automation
- Configuration-file support
- Thread-profiler integration
- Documentation improvements

When changing hot-path code, avoid allocation-heavy operations and run the benchmark and demo afterward.

## License

No license is currently declared in this repository. Add a `LICENSE` file before applying a license or distributing the project publicly.
