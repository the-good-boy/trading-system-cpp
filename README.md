# C++ Trading System

This project simulates an exchange and its trading clients in C++20. The exchange accepts limit orders over TCP, matches them, and publishes market data over UDP multicast. Trading clients rebuild their own order books, run simple strategies, and send orders back to the exchange.

The implementation includes a price-time-priority matching engine, single-producer/single-consumer queues, preallocated order storage, snapshot recovery, position and risk tracking, and a small order-book benchmark.

## Table of Contents

- [Overview](#overview)
- [Key Features](#key-features)
- [System Architecture](#system-architecture)
- [Request and Market-Data Flow](#request-and-market-data-flow)
- [Core Components](#core-components)
- [Matching Engine](#matching-engine)
- [Market Data and Recovery](#market-data-and-recovery)
- [Trading Strategies](#trading-strategies)
- [Implementation Details](#implementation-details)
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
    subgraph client["Trading client process"]
        direction TB
        consumer["Market-data consumer"]
        client_md_q["MEMarketUpdateLFQueue"]
        engine["Trade engine<br/>local book, features, positions"]
        strategy["Strategy"]
        manager["Order manager<br/>risk checks"]
        client_req_q["ClientRequestLFQueue"]
        gateway["Order gateway"]
        client_resp_q["ClientResponseLFQueue"]

        consumer -->|enqueue| client_md_q -->|dequeue| engine
        engine -->|book, trade, and order events| strategy
        strategy -->|order intent| manager
        manager -->|new or cancel request| engine
        engine -->|enqueue| client_req_q -->|dequeue| gateway
        gateway -->|enqueue| client_resp_q -->|dequeue| engine
    end

    subgraph exchange["Exchange process"]
        direction TB
        server["Order server"]
        sequencer["FIFO sequencer"]
        exchange_req_q["ClientRequestLFQueue"]
        matcher["Matching engine"]
        books["Ticker order books"]
        exchange_resp_q["ClientResponseLFQueue"]
        exchange_md_q["MEMarketUpdateLFQueue"]
        publisher["Market-data publisher"]
        snapshot_q["MDPMarketUpdateLFQueue"]
        snapshots["Snapshot synthesizer"]

        server -->|validate and timestamp| sequencer
        sequencer -->|enqueue ordered requests| exchange_req_q -->|dequeue| matcher
        matcher --> books
        matcher -->|enqueue responses| exchange_resp_q -->|dequeue| server
        matcher -->|enqueue updates| exchange_md_q -->|dequeue| publisher
        publisher -->|enqueue snapshot updates| snapshot_q -->|dequeue| snapshots
    end

    gateway <-->|TCP orders and responses| server
    publisher -.->|incremental UDP multicast| consumer
    snapshots -.->|snapshot UDP multicast<br/>during recovery| consumer

    classDef component fill:#f5f7fa,stroke:#526277,color:#172b4d,stroke-width:1px
    classDef queue fill:#e8f0fe,stroke:#356ac3,color:#17365d,stroke-width:1.5px
    class consumer,engine,strategy,manager,gateway,server,sequencer,matcher,books,publisher,snapshots component
    class client_md_q,client_req_q,client_resp_q,exchange_req_q,exchange_resp_q,exchange_md_q,snapshot_q queue
```

Blue nodes are in-process single-producer/single-consumer queues; the same queue type may appear in both processes as separate instances. Solid network links carry TCP orders and responses, while dashed links carry UDP multicast market data. The snapshot stream helps a client rebuild its local book after detecting a gap in the incremental stream.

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
    participant OrderManager as Order manager / risk checks
    participant TradeEngine
    participant OrderGateway
    participant OrderServer
    participant FIFOSequencer
    participant MatchingEngine

    Strategy->>OrderManager: Order intent
    OrderManager->>TradeEngine: Risk-approved new/cancel request
    TradeEngine->>OrderGateway: ClientRequestLFQueue
    OrderGateway->>OrderServer: TCP request + client sequence
    OrderServer->>FIFOSequencer: Validate and timestamp request
    FIFOSequencer->>MatchingEngine: ClientRequestLFQueue
    MatchingEngine->>MatchingEngine: Match or cancel order
    MatchingEngine-->>OrderServer: ClientResponseLFQueue
    OrderServer-->>OrderGateway: TCP response
    OrderGateway-->>TradeEngine: ClientResponseLFQueue
    TradeEngine-->>Strategy: Order update callback
```

The order path is:

1. A strategy submits an order intent to the order manager.
2. The order manager checks risk limits and sends an allowed request to the trade engine.
3. The order gateway sends the request with a client sequence number over TCP.
4. The exchange validates each client's sequence and orders pending requests by receive timestamp.
5. The matching engine processes requests and sends responses back through the order server.
6. The gateway puts each response on a queue for the trade engine to process.

### Market-data flow

```mermaid
sequenceDiagram
    participant MatchingEngine
    participant Publisher as Market-data publisher
    participant Synthesizer as Snapshot synthesizer
    participant Consumer as Market-data consumer
    participant TradeEngine

    MatchingEngine->>Publisher: MEMarketUpdateLFQueue
    Publisher-->>Consumer: Incremental update over UDP multicast
    Publisher->>Synthesizer: MDPMarketUpdateLFQueue
    Synthesizer-->>Consumer: Periodic snapshot over UDP multicast
    Consumer->>Consumer: Check sequence numbers
    opt Gap detected
        Consumer->>Consumer: Buffer updates and synchronize from snapshot
    end
    Consumer->>TradeEngine: MEMarketUpdateLFQueue
    TradeEngine->>TradeEngine: Update local order book and features
```

Incremental updates are the normal feed. The consumer checks their sequence numbers; when it detects a gap, it uses a snapshot and buffered incrementals to resynchronize before applying recovered updates to the trade engine.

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

The diagram below is an original view of how those structures relate in this implementation:

```mermaid
flowchart TB
    incoming["Incoming limit order"] --> match["Match against the best order<br/>on the opposite side"]
    match -->|Unfilled quantity remains| order_pool["Preallocated MEOrder pool"]
    order_pool --> order["Resting MEOrder"]

    order_lookup["Client/order lookup array<br/>client ID + order ID"] -->|locates| order
    level["MEOrdersAtPrice<br/>price + first_me_order"] -->|first order| order
    price_lookup["Price lookup array<br/>price % 256"] -->|locates| level

    level -->|BUY| bid_levels["Bid price levels<br/>linked, best price first"]
    level -->|SELL| ask_levels["Ask price levels<br/>linked, best price first"]
    best_bid["Best bid pointer"] --> bid_levels
    best_ask["Best ask pointer"] --> ask_levels

    order -->|next / previous links| next_order["Next MEOrder"]
    next_order -->|circular links| order
    level_pool["Preallocated MEOrdersAtPrice pool"] --> level
```

Each side keeps its price levels linked from best to worst. Orders at the same price are linked in arrival order, so matching starts with the oldest order at the best eligible price. The two fixed-size arrays provide direct lookup paths to resting orders and price levels; the pools provide storage for the linked nodes.

I use fixed-size `std::array` lookup tables in the default order book instead of `std::unordered_map`. The client/order and price-level ranges are bounded in this simulator, so array indexing avoids hashing and per-entry hash-table allocation. The trade-off is fixed capacity and memory reserved up front. The benchmark compares this implementation with an `std::unordered_map` version.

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

## Implementation Details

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

`LFQueue` reserves one slot to distinguish empty and full states. It is designed for one producer and one consumer, not as a general multi-producer/multi-consumer queue.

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

The benchmark generates a repeatable mix of new and cancel requests and reports RDTSC clock cycles per operation for the array-backed and `std::unordered_map` order books.

One run on my machine:

```text
ARRAY HASHMAP 27866 CLOCK CYCLES PER OPERATION.
UNORDERED-MAP HASHMAP 27884 CLOCK CYCLES PER OPERATION.
```

In this run, the array-backed version was 18 cycles per operation lower (about 0.06%). That is a very small difference, so this result alone does not establish a meaningful speedup. RDTSC results vary with CPU model, frequency scaling, virtualization, system load, and build configuration; repeat controlled runs before drawing conclusions.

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

The implementation uses preallocated storage, non-blocking sockets, and dedicated processing threads. Actual performance also depends on:

- CPU topology
- NUMA allocation
- Logging volume
- Process scheduling
- Hardware timestamping

Asynchronous logging is separated from hot-path component threads but can still add significant I/O and memory traffic. Debug builds and extensive logging should not be used for performance measurements.

## Limitations

- Educational implementation rather than a production exchange
- Linux-specific networking and thread-affinity APIs
- RDTSC measurements are architecture-sensitive
- Snapshot recovery depends on multicast behavior and sequence validity
- No persistent journal or database
- No replay from disk
- No authentication or authorization
- No formal automated test suite
- No production-grade fault recovery
- No cross-network multicast guarantee
- No GUI or web interface
