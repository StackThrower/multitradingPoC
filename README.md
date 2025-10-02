# Multi-threaded Sharded Order Processing (Java 21+, Virtual Threads)

A self-contained PoC that demonstrates:
- Parallel order ingestion with multiple producers
- Sharding by key (customerId) with one worker per shard
- Bounded per-shard queues (backpressure)
- Per-key ordering guarantees across the entire system
- Pipeline processing: validate → enrich → persist (simulated delays)
- Retry with exponential backoff for transient stage errors
- Metrics every 3 seconds: processed, failed, avg latency, p95, p99, backpressure, total queued, max queue fill
- Dynamic shard scale-up based on queue fill
- Virtual threads (Project Loom) everywhere (producers/workers/reporters), no external frameworks
- Optional HdrHistogram integration for accurate latency percentiles

The entire PoC is a single file: `PoC.java`.


## Quick start

Requirements:
- Java 21 or newer (virtual threads are GA since Java 21)
- macOS or Linux shell (commands below use zsh/bash)

From the project root (where `PoC.java` is located):

```zsh
cd /Users/vs/Projects/multitradingPoC

# Compile targeting Java 21 APIs
javac --release 21 PoC.java

# Run
java PoC
```

You’ll see metrics printed every 3 seconds while the system runs, and a final summary on exit.

Example metrics line:
```
[Metrics] shards=8, queuesTotal=4109, processed=3458, failed=0, done=3458/2000, avg=5.428 ms, p95=16.777 ms, p99=16.777 ms, backpressure=1171, maxQueueFill=100%
```

- shards: current number of shard workers
- queuesTotal: sum of queue sizes across shards
- processed: successfully processed orders
- failed: orders that ultimately failed after retries
- done: processed + failed vs total planned
- avg: average end-to-end latency (ms) for successes
- p95/p99: 95/99th percentile latency (ms), from creation to completion
- backpressure: number of dispatcher offer timeouts (indicates pressure)
- maxQueueFill: the highest fill ratio among shard queues

When all orders have been processed (success or failure), a final `[Final]` metrics line is printed and the program exits gracefully.


## Run with HdrHistogram (optional)

By default, PoC uses an embedded lightweight histogram to estimate percentiles. For accurate p95/p99, you can add the real HdrHistogram jar to the classpath. The program auto-detects it via reflection and prints:
```
[Metrics] Using real HdrHistogram
```

Steps:
```zsh
cd /Users/vs/Projects/multitradingPoC

# Download HdrHistogram jar
mkdir -p lib
curl -L -o lib/HdrHistogram-2.1.12.jar \
  https://repo1.maven.org/maven2/org/hdrhistogram/HdrHistogram/2.1.12/HdrHistogram-2.1.12.jar

# Compile and run with the jar on classpath
javac --release 21 PoC.java
java -cp .:lib/HdrHistogram-2.1.12.jar PoC
```


## What this PoC simulates

- Producers (virtual threads) generate orders for many customers (keys) and send them to a dispatcher.
- Dispatcher computes a shard index from `customerId.hashCode()` and enqueues into that shard’s bounded queue. It uses timed offers to enforce backpressure and counts timeouts.
- Each shard has one worker (virtual thread) that consumes from its queue and processes orders through a 3-stage pipeline: validate → enrich → persist. Each stage has a random delay and a small transient failure probability; stages retry with exponential backoff.
- Per-key ordering is guaranteed by a global `PerKeyOrderGate`. If a worker dequeues an out-of-order item for a given customer, it requeues the item to the tail and continues with other work. Once the preceding sequence completes, the gate advances and the next sequence is allowed.
- A scaler virtual thread monitors queue fill and scales the number of shards up when sustained pressure occurs (no scale-down in this PoC).
- A reporter virtual thread emits metrics every 3 seconds.
- On completion (all orders processed or failed), the program shuts down gracefully.


## Configuration knobs (in `PoC.java`)

At the top of `PoC.java`, adjust these constants as needed:

- Load & producers
  - `NUM_PRODUCERS` – producer virtual threads (default: CPU cores, min 4)
  - `NUM_CUSTOMERS` – number of distinct keys (default: 200 for a fast demo)
  - `ORDERS_PER_CUSTOMER` – orders per key (default: 10) — total orders = `NUM_CUSTOMERS * ORDERS_PER_CUSTOMER`
- Queues & backpressure
  - `QUEUE_CAPACITY` – per-shard bounded queue size (default: 1024)
  - `DISPATCH_OFFER_TIMEOUT_MS` – dispatcher’s timed offer before counting a backpressure event (default: 50ms)
- Pipeline delays & errors
  - `VALIDATE_MAX_MS` (default 3), `ENRICH_MAX_MS` (5), `PERSIST_MAX_MS` (7) – random stage delays up to these maxima
  - `VALIDATE_FAIL_PROB` (default 0.01), `ENRICH_FAIL_PROB` (0.01), `PERSIST_FAIL_PROB` (0.02) – transient failure probabilities
- Retry policy
  - `MAX_RETRIES` (3), `INITIAL_BACKOFF_MS` (10), `MAX_BACKOFF_MS` (200)
- Metrics
  - `METRICS_EVERY_SECONDS` (3)
- Dynamic scaling
  - `INITIAL_SHARDS` (4), `MAX_SHARDS` (16)
  - `SCALER_CHECK_SECONDS` (5), `SCALE_UP_THRESHOLD` (0.70), `SCALE_UP_STEP` (2)

To watch sustained metrics and scaling, increase `NUM_CUSTOMERS` and/or `ORDERS_PER_CUSTOMER`.


## Architecture at a glance

- Producers: Virtual threads generating orders concurrently; each order includes `(customerId, seq)`, with `seq` strictly increasing per key.
- Dispatcher: Determines shard by hashing `customerId`. Offers to the shard’s `ArrayBlockingQueue` with timeout; increments a backpressure counter if the offer times out.
- Shard workers: One virtual-thread worker per shard; process orders in batches sequentially. If an order is out-of-turn for its customer, it’s requeued to the tail to avoid head-of-line blocking and preserve global per-key order.
- PerKeyOrderGate: Tracks the next expected sequence per key; provides a non-blocking `isTurn(key, seq)` and a completion method `onProcessed(key, seq)` to advance.
- Pipeline: `validate → enrich → persist` with simulated delays and transient error probabilities; stages have exponential backoff retry.
- Metrics: LongAdders for throughput and latency aggregation; latency histogram abstraction selecting HdrHistogram if present.
- Scaler: Scale-up on pressure; uses `maxQueueFillRatio()` across shards.
- Graceful shutdown: Waits for all orders (success or failure), then stops reporter/scaler/workers and prints a final metrics line.


## Verifying ordering per customer

This PoC doesn’t print per-order logs by default (to keep console noise manageable). Some quick ways to convince yourself ordering is preserved:
- Temporarily reduce load (e.g., `NUM_CUSTOMERS = 3`, `ORDERS_PER_CUSTOMER = 20`) and add a debug print in the worker right before processing. You should see strictly increasing `seq` values per `customerId`.
- Alternatively, instrument the code to record the last `seq` seen per key and assert `seq == last + 1`.


## Troubleshooting

- No output appears when running:
  - Ensure you compiled and executed from the same directory that contains `PoC.java`.
  - Try: `javac --release 21 PoC.java && java PoC` (without piping to `head`/`sed`).
  - If the run finishes very quickly (with small loads), you may only see the final lines.
- Java version issues:
  - Virtual threads require Java 21 or newer. Check:
    ```zsh
    java -version
    javac -version
    ```
  - If you have multiple JDKs installed, ensure your `PATH` points to a 21+ JDK. On macOS with Homebrew:
    ```zsh
    brew install openjdk@21
    /usr/libexec/java_home -V
    export JAVA_HOME=$(/usr/libexec/java_home -v 21)
    export PATH="$JAVA_HOME/bin:$PATH"
    ```
- Want more sustained metrics and visible scaling?
  - Increase `NUM_CUSTOMERS` and/or `ORDERS_PER_CUSTOMER`.
  - Reduce `QUEUE_CAPACITY` to induce backpressure sooner.
- Too slow/too fast?
  - Decrease/increase the stage delays (`VALIDATE_MAX_MS`, etc.).


## Sample commands

- Run default (fast demo ~2000 orders):
```zsh
cd /Users/vs/Projects/multitradingPoC
javac --release 21 PoC.java
java PoC
```

- Heavier demo (increase orders):
```zsh
cd /Users/vs/Projects/multitradingPoC
# Edit PoC.java: set NUM_CUSTOMERS=2000, ORDERS_PER_CUSTOMER=25 (50k orders), optionally raise MAX_SHARDS
javac --release 21 PoC.java
java PoC
```

- With HdrHistogram:
```zsh
cd /Users/vs/Projects/multitradingPoC
mkdir -p lib
curl -L -o lib/HdrHistogram-2.1.12.jar \
  https://repo1.maven.org/maven2/org/hdrhistogram/HdrHistogram/2.1.12/HdrHistogram-2.1.12.jar
javac --release 21 PoC.java
java -cp .:lib/HdrHistogram-2.1.12.jar PoC
```


## Notes and future extensions

- Dynamic scaling is scale-up only in this PoC. Scale-down requires careful draining and worker retirement; can be added.
- The per-key ordering gate is intentionally global, so ordering is preserved even when shard count changes.
- Using virtual threads lets us run many producers and workers efficiently without the overhead of platform threads.
- For real systems, consider:
  - Persistent queues or logs (e.g., Kafka) instead of in-memory queues
  - Idempotent persistence, dead-letter queues, and circuit breakers
  - Structured logging and tracing, per-stage latency metrics
  - Graceful scale-down and shard rebalancing strategies


## Project structure

```
/Users/vs/Projects/multitradingPoC
├── PoC.java        # Single-file implementation of the whole PoC
└── README.md       # This file
```

