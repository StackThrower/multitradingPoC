import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;

/**
 * PoC: Parallel order processing with per-customer ordering guarantees using sharding, bounded queues (backpressure),
 * virtual threads (Project Loom), retry with exponential backoff, pipeline (validate -> enrich -> persist),
 * periodic metrics (processed, failed, avg latency) and p95/p99 via HDR-like histogram (with optional real HdrHistogram if on classpath),
 * producers and dynamic shard scaling.
 *
 * Run: javac PoC.java && java PoC
 * Requires Java 21+ for virtual threads. (Loom)
 */
public class PoC {
    // ------------------------------- Config -------------------------------
    static final int INITIAL_SHARDS = 4;                  // initial number of shard workers
    static final int MAX_SHARDS = 16;                     // max shards to scale up to
    static final int QUEUE_CAPACITY = 1024;               // bounded queue size per shard (backpressure)
    static final int NUM_PRODUCERS = Math.max(4, Runtime.getRuntime().availableProcessors());
    static final int NUM_CUSTOMERS = 2_000;               // number of distinct customers (keys)
    static final int ORDERS_PER_CUSTOMER = 25;            // total orders per customer (=> total orders)
    static final long DISPATCH_OFFER_TIMEOUT_MS = 50;     // dispatcher backpressure timeout per attempt
    static final int METRICS_EVERY_SECONDS = 3;           // periodic metrics print interval

    // Retry policy
    static final int MAX_RETRIES = 3;                     // max retries per stage total
    static final long INITIAL_BACKOFF_MS = 10;            // initial backoff for exponential retry
    static final long MAX_BACKOFF_MS = 200;               // cap backoff

    // Dynamic scaling
    static final int SCALER_CHECK_SECONDS = 5;            // scaler cadence
    static final double SCALE_UP_THRESHOLD = 0.70;        // if any shard queue fill ratio exceeds this -> scale up
    static final int SCALE_UP_STEP = 2;                   // add this many shards when scaling up

    // Processing delays (simulate real work)
    static final int VALIDATE_MAX_MS = 5;
    static final int ENRICH_MAX_MS = 7;
    static final int PERSIST_MAX_MS = 10;

    // Random failure probabilities per stage (0.0 - 1.0)
    static final double VALIDATE_FAIL_PROB = 0.01;
    static final double ENRICH_FAIL_PROB = 0.01;
    static final double PERSIST_FAIL_PROB = 0.02;

    // ------------------------------- Data model -------------------------------
    static final class Order {
        final long id;              // global id
        final String customerId;    // key
        final long seq;             // per-customer sequential number (starts at 1)
        final long createdNanos;    // for latency metrics

        Order(long id, String customerId, long seq, long createdNanos) {
            this.id = id;
            this.customerId = customerId;
            this.seq = seq;
            this.createdNanos = createdNanos;
        }
    }

    // ------------------------------- Metrics -------------------------------
    static final class Metrics {
        final LongAdder processed = new LongAdder();
        final LongAdder failed = new LongAdder();
        final LongAdder totalLatencyNanos = new LongAdder(); // successful only
        final LongAdder backpressureBlocks = new LongAdder();
        final LatencyTracker latencyTracker = LatencyTracker.create();

        void onSuccess(long latencyNanos) {
            processed.increment();
            totalLatencyNanos.add(latencyNanos);
            latencyTracker.recordMicros(TimeUnit.NANOSECONDS.toMicros(latencyNanos));
        }
        void onFailed() {
            failed.increment();
        }
        long processed() { return processed.sum(); }
        long failed() { return failed.sum(); }
        double avgLatencyMs() {
            long p = processed();
            if (p == 0) return 0.0;
            return totalLatencyNanos.sum() / 1_000_000.0 / p;
        }
    }

    interface LatencyTracker {
        void recordMicros(long micros);
        long valueAtPercentile(double percentile);

        static LatencyTracker create() {
            // Try to use real HdrHistogram via reflection if available on classpath
            try {
                return new HdrLatencyTracker();
            } catch (Throwable t) {
                return new SimpleLatencyHistogram();
            }
        }
    }

    // Reflection-based adapter for org.HdrHistogram.Histogram without compile-time dependency.
    static final class HdrLatencyTracker implements LatencyTracker {
        private final Object histogram;
        private final java.lang.reflect.Method recordValue;
        private final java.lang.reflect.Method getValueAtPercentile;

        HdrLatencyTracker() throws Exception {
            ClassLoader cl = Thread.currentThread().getContextClassLoader();
            Class<?> histClass = Class.forName("org.HdrHistogram.Histogram", false, cl);
            // histogram in microseconds: 1 to 1 hour range
            this.histogram = histClass.getConstructor(long.class, long.class, int.class)
                    .newInstance(1L, 3_600_000_000L, 3);
            this.recordValue = histClass.getMethod("recordValue", long.class);
            this.getValueAtPercentile = histClass.getMethod("getValueAtPercentile", double.class);
            System.out.println("[Metrics] Using real HdrHistogram");
        }

        @Override
        public void recordMicros(long micros) {
            try { recordValue.invoke(histogram, micros); } catch (Exception ignored) {}
        }
        @Override
        public long valueAtPercentile(double percentile) {
            try { return (long) (double) getValueAtPercentile.invoke(histogram, percentile); }
            catch (Exception e) { return -1; }
        }
    }

    // A tiny HDR-like histogram with logarithmic buckets. Not precise, but good enough for a PoC.
    static final class SimpleLatencyHistogram implements LatencyTracker {
        // Buckets: powers-of-two microseconds from 1us up to ~16s (2^24 us)
        private static final int BUCKETS = 25; // [0..24] => max ~16,777,216us (~16.7s)
        private final LongAdder[] counts = new LongAdder[BUCKETS];
        private final LongAdder totalCount = new LongAdder();
        SimpleLatencyHistogram() { for (int i = 0; i < BUCKETS; i++) counts[i] = new LongAdder(); }
        @Override
        public void recordMicros(long micros) {
            if (micros <= 0) micros = 1;
            int idx = 63 - Long.numberOfLeadingZeros(micros); // floor(log2(micros))
            if (idx < 0) idx = 0; if (idx >= BUCKETS) idx = BUCKETS - 1;
            counts[idx].increment();
            totalCount.increment();
        }
        @Override
        public long valueAtPercentile(double percentile) {
            long total = totalCount.sum();
            if (total == 0) return 0;
            long rank = (long)Math.ceil(percentile / 100.0 * total);
            long cum = 0;
            for (int i = 0; i < BUCKETS; i++) {
                cum += counts[i].sum();
                if (cum >= rank) {
                    // upper bound of the bucket as an estimate
                    long upper = (1L << (i + 1)) - 1; // microseconds
                    return upper;
                }
            }
            return (1L << (BUCKETS)) - 1;
        }
    }

    // ------------------------------- Ordering gate per key -------------------------------
    static final class PerKeyOrderGate {
        static final class KeyState { long nextExpected = 1; }
        private final ConcurrentHashMap<String, KeyState> map = new ConcurrentHashMap<>();
        void awaitTurn(String key, long seq) throws InterruptedException {
            KeyState ks = map.computeIfAbsent(key, k -> new KeyState());
            synchronized (ks) {
                while (seq != ks.nextExpected) {
                    ks.wait();
                }
            }
        }
        boolean isTurn(String key, long seq) {
            KeyState ks = map.computeIfAbsent(key, k -> new KeyState());
            synchronized (ks) { return seq == ks.nextExpected; }
        }
        void onProcessed(String key, long seq) {
            KeyState ks = map.get(key);
            if (ks == null) return;
            synchronized (ks) {
                if (seq == ks.nextExpected) {
                    ks.nextExpected++;
                    ks.notifyAll();
                }
            }
        }
    }

    // ------------------------------- Pipeline processor -------------------------------
    static final class PipelineProcessor {
        private final Random rnd = new Random();

        void process(Order order) throws Exception {
            // validate -> enrich -> persist with simulated delays and stage-specific failures
            withRetry(() -> validate(order), "validate");
            withRetry(() -> enrich(order), "enrich");
            withRetry(() -> persist(order), "persist");
        }

        private void validate(Order o) throws Exception { maybeSleep(VALIDATE_MAX_MS); maybeFail(VALIDATE_FAIL_PROB, "validate"); }
        private void enrich(Order o) throws Exception { maybeSleep(ENRICH_MAX_MS); maybeFail(ENRICH_FAIL_PROB, "enrich"); }
        private void persist(Order o) throws Exception { maybeSleep(PERSIST_MAX_MS); maybeFail(PERSIST_FAIL_PROB, "persist"); }

        private void maybeSleep(int maxMs) throws InterruptedException {
            int sleep = (maxMs <= 0) ? 0 : ThreadLocalRandom.current().nextInt(maxMs + 1);
            if (sleep > 0) Thread.sleep(sleep);
        }
        private void maybeFail(double prob, String stage) throws Exception {
            if (ThreadLocalRandom.current().nextDouble() < prob) throw new Exception("stage " + stage + " transient error");
        }

        @FunctionalInterface interface CheckedRunnable { void run() throws Exception; }
        private void withRetry(CheckedRunnable r, String stage) throws Exception {
            long backoff = INITIAL_BACKOFF_MS;
            int attempt = 0;
            while (true) {
                try {
                    r.run();
                    return;
                } catch (InterruptedException ie) {
                    throw ie;
                } catch (Exception e) {
                    attempt++;
                    if (attempt > MAX_RETRIES) throw e;
                    Thread.sleep(backoff);
                    backoff = Math.min(MAX_BACKOFF_MS, backoff * 2);
                }
            }
        }
    }

    // ------------------------------- Shard, Dispatcher, Manager -------------------------------
    static final class Shard {
        final int id;
        final BlockingQueue<Order> queue;
        volatile boolean stop = false;
        final Thread worker;
        final Metrics metrics;
        final PerKeyOrderGate gate;
        final PipelineProcessor processor = new PipelineProcessor();
        final LongAdder inFlight = new LongAdder();
        final BooleanSupplier isAllProduced;
        final CountDownLatch doneLatch;

        Shard(int id, int capacity, Metrics metrics, PerKeyOrderGate gate, BooleanSupplier isAllProduced, CountDownLatch doneLatch) {
            this.id = id;
            this.queue = new ArrayBlockingQueue<>(capacity);
            this.metrics = metrics;
            this.gate = gate;
            this.isAllProduced = isAllProduced;
            this.doneLatch = doneLatch;
            this.worker = Thread.ofVirtual().name("shard-worker-" + id).start(this::run);
        }

        void run() {
            try {
                while (true) {
                    Order o = queue.poll(200, TimeUnit.MILLISECONDS);
                    if (o == null) {
                        if (stop && queue.isEmpty() && isAllProduced.getAsBoolean()) break;
                        continue;
                    }
                    // If it's not this key's turn yet, push back to the tail and try other work
                    if (!gate.isTurn(o.customerId, o.seq)) {
                        boolean requeued = false;
                        while (!requeued) {
                            if (stop && isAllProduced.getAsBoolean()) break;
                            requeued = queue.offer(o, 50, TimeUnit.MILLISECONDS);
                            if (!requeued) Thread.yield();
                        }
                        continue;
                    }

                    inFlight.increment();
                    long start = o.createdNanos; // end-to-end latency from creation
                    try {
                        // process pipeline
                        processor.process(o);
                        long lat = System.nanoTime() - start;
                        metrics.onSuccess(lat);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    } catch (Exception ex) {
                        metrics.onFailed();
                    } finally {
                        // advance order turn for this key regardless of success
                        gate.onProcessed(o.customerId, o.seq);
                        inFlight.decrement();
                        doneLatch.countDown();
                    }
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }

        int queueSize() { return queue.size(); }
        void stop() { this.stop = true; }
    }

    static final class ShardManager {
        final List<Shard> shards = new CopyOnWriteArrayList<>();
        final Metrics metrics;
        final PerKeyOrderGate gate;
        final AtomicInteger shardCount = new AtomicInteger();
        final BooleanSupplier isAllProduced;
        final CountDownLatch doneLatch;

        ShardManager(int initialShards, Metrics metrics, PerKeyOrderGate gate, BooleanSupplier isAllProduced, CountDownLatch doneLatch) {
            this.metrics = metrics;
            this.gate = gate;
            this.isAllProduced = isAllProduced;
            this.doneLatch = doneLatch;
            scaleUpTo(initialShards);
        }

        int shardCount() { return shardCount.get(); }

        Shard shardForKey(String key) {
            List<Shard> snap = this.shards;
            int n = snap.size();
            int idx = Math.floorMod(key.hashCode(), n);
            return snap.get(idx);
        }

        synchronized void scaleUpTo(int newCount) {
            int cur = shardCount.get();
            if (newCount <= cur) return;
            int add = newCount - cur;
            for (int i = 0; i < add; i++) {
                int id = cur + i;
                Shard s = new Shard(id, QUEUE_CAPACITY, metrics, gate, isAllProduced, doneLatch);
                shards.add(s);
            }
            shardCount.set(newCount);
            System.out.println("[Scaler] Scaled up shards: " + cur + " -> " + newCount);
        }

        void gracefulStopAndJoin() {
            // signal stop, then wait for workers to finish
            for (Shard s : shards) s.stop();
            // nothing to join because we used start(); we cannot join virtual thread? We can join by Thread::join
            for (Shard s : shards) {
                try { s.worker.join(); } catch (InterruptedException ignored) {}
            }
        }

        double maxQueueFillRatio() {
            double max = 0.0;
            for (Shard s : shards) {
                max = Math.max(max, s.queueSize() / (double) QUEUE_CAPACITY);
            }
            return max;
        }

        int totalQueueSize() {
            int sum = 0;
            for (Shard s : shards) sum += s.queueSize();
            return sum;
        }
    }

    static final class Dispatcher {
        final ShardManager manager;
        final Metrics metrics;
        Dispatcher(ShardManager manager, Metrics metrics) { this.manager = manager; this.metrics = metrics; }
        void dispatch(Order order) throws InterruptedException {
            while (true) {
                Shard shard = manager.shardForKey(order.customerId);
                if (shard.queue.offer(order, DISPATCH_OFFER_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                    return; // enqueued
                }
                metrics.backpressureBlocks.increment();
                // Retry: shard might be full or rescaled, try again (possibly different shard if shard count changed)
            }
        }
    }

    // ------------------------------- Producers -------------------------------
    static final class Producers {
        final int numProducers;
        final int numCustomers;
        final int ordersPerCustomer;
        final Dispatcher dispatcher;
        final AtomicLong globalOrderId = new AtomicLong(0);
        final ConcurrentMap<String, AtomicLong> customerSeq = new ConcurrentHashMap<>();
        final List<String> customerIds;
        final LongAdder producedCount = new LongAdder();

        Producers(int numProducers, int numCustomers, int ordersPerCustomer, Dispatcher dispatcher) {
            this.numProducers = numProducers;
            this.numCustomers = numCustomers;
            this.ordersPerCustomer = ordersPerCustomer;
            this.dispatcher = dispatcher;
            this.customerIds = new ArrayList<>(numCustomers);
            for (int i = 0; i < numCustomers; i++) {
                String id = "cust-" + i;
                customerIds.add(id);
                customerSeq.put(id, new AtomicLong(0));
            }
        }

        long totalPlanned() { return (long) numCustomers * ordersPerCustomer; }

        void startAndAwait(BooleanSupplier shutdownFlag) {
            CountDownLatch producersDone = new CountDownLatch(numProducers);
            for (int i = 0; i < numProducers; i++) {
                final int idx = i;
                Thread.ofVirtual().name("producer-" + i).start(() -> {
                    try {
                        produceLoop(idx);
                    } finally {
                        producersDone.countDown();
                    }
                });
            }
            try { producersDone.await(); } catch (InterruptedException ignored) {}
        }

        private void produceLoop(int producerIndex) {
            ThreadLocalRandom rnd = ThreadLocalRandom.current();
            while (producedCount.sum() < totalPlanned()) {
                int custIdx = rnd.nextInt(numCustomers);
                String customerId = customerIds.get(custIdx);
                AtomicLong seq = customerSeq.get(customerId);
                long nextSeq = seq.incrementAndGet();
                if (nextSeq > ordersPerCustomer) {
                    // this customer finished; undo increment and try another
                    seq.decrementAndGet();
                    continue;
                }
                long id = globalOrderId.incrementAndGet();
                Order o = new Order(id, customerId, nextSeq, System.nanoTime());
                boolean dispatched = false;
                while (!dispatched) {
                    try {
                        dispatcher.dispatch(o);
                        dispatched = true;
                        producedCount.increment();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }
    }

    // ------------------------------- Metrics Reporter & Scaler -------------------------------
    static final class MetricsReporter implements Runnable {
        final Metrics metrics;
        final ShardManager shardManager;
        final LongSupplier totalPlanned;
        final LongSupplier totalDone; // processed + failed
        final AtomicBoolean stop;
        MetricsReporter(Metrics metrics, ShardManager shardManager, LongSupplier totalPlanned, LongSupplier totalDone, AtomicBoolean stop) {
            this.metrics = metrics; this.shardManager = shardManager; this.totalPlanned = totalPlanned; this.totalDone = totalDone; this.stop = stop;
        }
        @Override public void run() {
            while (!stop.get()) {
                printOnce();
                try { Thread.sleep(METRICS_EVERY_SECONDS * 1000L); } catch (InterruptedException e) { return; }
            }
            // final print
            printOnce();
        }
        private void printOnce() {
            long processed = metrics.processed();
            long failed = metrics.failed();
            long total = totalPlanned.getAsLong();
            long done = totalDone.getAsLong();
            double p95ms = metrics.latencyTracker.valueAtPercentile(95.0) / 1000.0; // micros -> ms
            double p99ms = metrics.latencyTracker.valueAtPercentile(99.0) / 1000.0;
            System.out.printf(Locale.US,
                    "[Metrics] shards=%d, queuesTotal=%d, processed=%d, failed=%d, done=%d/%d, avg=%.3f ms, p95=%.3f ms, p99=%.3f ms, backpressure=%d, maxQueueFill=%.0f%%%n",
                    shardManager.shardCount(), shardManager.totalQueueSize(), processed, failed, done, total,
                    metrics.avgLatencyMs(), p95ms, p99ms, metrics.backpressureBlocks.sum(), shardManager.maxQueueFillRatio() * 100.0);
        }
    }

    static final class Scaler implements Runnable {
        final ShardManager manager;
        final AtomicBoolean stop;
        Scaler(ShardManager manager, AtomicBoolean stop) { this.manager = manager; this.stop = stop; }
        @Override public void run() {
            while (!stop.get()) {
                try { Thread.sleep(SCALER_CHECK_SECONDS * 1000L); } catch (InterruptedException e) { return; }
                double fill = manager.maxQueueFillRatio();
                if (fill >= SCALE_UP_THRESHOLD) {
                    int cur = manager.shardCount();
                    int target = Math.min(MAX_SHARDS, cur + SCALE_UP_STEP);
                    if (target > cur) manager.scaleUpTo(target);
                }
            }
        }
    }

    // ------------------------------- Main -------------------------------
    public static void main(String[] args) throws Exception {
        // Validate Java version for virtual threads
        String ver = System.getProperty("java.version");
        System.out.println("Java version: " + ver + " (requires 21+ for virtual threads)");

        Metrics metrics = new Metrics();
        PerKeyOrderGate gate = new PerKeyOrderGate();

        // Planning
        long totalOrders = (long) NUM_CUSTOMERS * ORDERS_PER_CUSTOMER;
        CountDownLatch processedDone = new CountDownLatch((int) totalOrders);
        AtomicBoolean allProducedFlag = new AtomicBoolean(false);
        BooleanSupplier isAllProduced = allProducedFlag::get;

        // Shard manager and dispatcher
        ShardManager shardManager = new ShardManager(INITIAL_SHARDS, metrics, gate, isAllProduced, processedDone);
        Dispatcher dispatcher = new Dispatcher(shardManager, metrics);

        // Producers
        Producers producers = new Producers(NUM_PRODUCERS, NUM_CUSTOMERS, ORDERS_PER_CUSTOMER, dispatcher);

        // Reporter & Scaler
        AtomicBoolean stopBg = new AtomicBoolean(false);
        Thread reporter = Thread.ofVirtual().name("metrics-reporter").start(
                new MetricsReporter(metrics, shardManager, producers::totalPlanned, () -> metrics.processed() + metrics.failed(), stopBg));
        Thread scaler = Thread.ofVirtual().name("scaler").start(new Scaler(shardManager, stopBg));

        long t0 = System.nanoTime();

        // Start producers (blocking until they finish producing)
        producers.startAndAwait(stopBg::get);
        allProducedFlag.set(true);
        System.out.println("[Main] All producers finished enqueuing");

        // Wait for all processing complete (success or failed)
        processedDone.await();
        long t1 = System.nanoTime();
        System.out.println("[Main] All orders processed (success+failed) in " + Duration.ofNanos(t1 - t0).toMillis() + " ms");

        // Shutdown background tasks and workers
        stopBg.set(true);
        try { reporter.join(); } catch (InterruptedException ignored) {}
        try { scaler.join(); } catch (InterruptedException ignored) {}

        shardManager.gracefulStopAndJoin();

        // Final metrics
        long processed = metrics.processed();
        long failed = metrics.failed();
        double p95ms = metrics.latencyTracker.valueAtPercentile(95.0) / 1000.0;
        double p99ms = metrics.latencyTracker.valueAtPercentile(99.0) / 1000.0;
        System.out.printf(Locale.US,
                "[Final] shards=%d, processed=%d, failed=%d, avg=%.3f ms, p95=%.3f ms, p99=%.3f ms, backpressure=%d%n",
                shardManager.shardCount(), processed, failed, metrics.avgLatencyMs(), p95ms, p99ms, metrics.backpressureBlocks.sum());

        System.out.println("Done.");
    }
}
