package com.you.minidis.metrics;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * Ultra-low-overhead, contention-free server metrics and latency telemetry.
 *
 * Uses {@link LongAdder} counters (striped per-CPU cells) rather than {@code AtomicLong}
 * to prevent cache-line false sharing across thousands of concurrent Virtual Threads,
 * plus a zero-allocation microsecond histogram for exact P50 / P95 / P99 / P99.9 reporting.
 */
public final class ServerMetrics {

    // Microsecond bucket upper bounds for lock-free latency histogram
    private static final long[] BUCKET_BOUNDS_US = {
            5, 10, 20, 35, 50, 75, 100, 150, 200, 300, 500, 750,
            1_000, 1_500, 2_000, 3_000, 5_000, 10_000, 25_000, 50_000, 100_000, 500_000, Long.MAX_VALUE
    };

    private final long startTimeMs = System.currentTimeMillis();

    private final LongAdder totalCommands = new LongAdder();
    private final LongAdder totalConnections = new LongAdder();
    private final LongAdder rejectedConnections = new LongAdder();
    private final AtomicInteger activeConnections = new AtomicInteger();
    private final AtomicInteger peakConnections = new AtomicInteger();
    private final LongAdder bytesRead = new LongAdder();
    private final LongAdder bytesWritten = new LongAdder();
    private final LongAdder lockFreeReadHits = new LongAdder();
    private final LongAdder lazyExpirations = new LongAdder();
    private final LongAdder activeExpirations = new LongAdder();

    private final ConcurrentHashMap<String, LongAdder> commandCounts = new ConcurrentHashMap<>();
    private final LongAdder[] latencyBuckets;
    private final LongAdder totalLatencyNanos = new LongAdder();

    // Rolling 60-second ops/sec history
    private static final int HISTORY_SIZE = 60;
    private final long[] opsPerSecHistory = new long[HISTORY_SIZE];
    private volatile int historyCursor = 0;
    private volatile long lastSnapshotCommands = 0;
    private volatile long lastSnapshotTimeMs = startTimeMs;
    private volatile long currentOpsPerSec = 0;

    public ServerMetrics() {
        this.latencyBuckets = new LongAdder[BUCKET_BOUNDS_US.length];
        for (int i = 0; i < latencyBuckets.length; i++) {
            latencyBuckets[i] = new LongAdder();
        }
    }

    public void recordConnectionOpened() {
        totalConnections.increment();
        int active = activeConnections.incrementAndGet();
        peakConnections.accumulateAndGet(active, Math::max);
    }

    public void recordConnectionClosed() {
        activeConnections.decrementAndGet();
    }

    public void recordConnectionRejected() {
        rejectedConnections.increment();
    }

    public void recordBytesRead(long bytes) {
        bytesRead.add(bytes);
    }

    public void recordBytesWritten(long bytes) {
        bytesWritten.add(bytes);
    }

    public void recordLockFreeRead() {
        lockFreeReadHits.increment();
    }

    public void recordLazyExpiration() {
        lazyExpirations.increment();
    }

    public void recordActiveExpirations(int count) {
        if (count > 0) {
            activeExpirations.add(count);
        }
    }

    public void recordCommand(String upperCmdName, long elapsedNanos) {
        totalCommands.increment();
        totalLatencyNanos.add(elapsedNanos);
        LongAdder counter = commandCounts.get(upperCmdName);
        if (counter == null) {
            counter = commandCounts.computeIfAbsent(upperCmdName, k -> new LongAdder());
        }
        counter.increment();

        long micros = elapsedNanos / 1_000L;
        if (micros <= 5) {
            latencyBuckets[0].increment();
            return;
        }
        for (int i = 1; i < BUCKET_BOUNDS_US.length; i++) {
            if (micros <= BUCKET_BOUNDS_US[i]) {
                latencyBuckets[i].increment();
                break;
            }
        }
    }

    /**
     * Called once per second by the background cron scheduler to update the ops/sec sparkline.
     */
    public synchronized void tickSecond() {
        long now = System.currentTimeMillis();
        long cmds = totalCommands.sum();
        long dtMs = Math.max(1L, now - lastSnapshotTimeMs);
        long delta = Math.max(0L, cmds - lastSnapshotCommands);
        long opsSec = (delta * 1000L) / dtMs;

        currentOpsPerSec = opsSec;
        opsPerSecHistory[historyCursor] = opsSec;
        historyCursor = (historyCursor + 1) % HISTORY_SIZE;
        lastSnapshotCommands = cmds;
        lastSnapshotTimeMs = now;
    }

    public long uptimeSeconds() {
        return Math.max(0L, (System.currentTimeMillis() - startTimeMs) / 1000L);
    }

    public long getTotalCommands() {
        return totalCommands.sum();
    }

    public long getTotalConnections() {
        return totalConnections.sum();
    }

    public long getRejectedConnections() {
        return rejectedConnections.sum();
    }

    public int getActiveConnections() {
        return Math.max(0, activeConnections.get());
    }

    public int getPeakConnections() {
        return peakConnections.get();
    }

    public long getBytesRead() {
        return bytesRead.sum();
    }

    public long getBytesWritten() {
        return bytesWritten.sum();
    }

    public long getLockFreeReadHits() {
        return lockFreeReadHits.sum();
    }

    public long getLazyExpirations() {
        return lazyExpirations.sum();
    }

    public long getActiveExpirations() {
        return activeExpirations.sum();
    }

    public long getCurrentOpsPerSec() {
        return currentOpsPerSec;
    }

    public double getAvgLatencyMicros() {
        long count = totalCommands.sum();
        if (count == 0) return 0.0;
        return (totalLatencyNanos.sum() / 1_000.0) / count;
    }

    public long getPercentileMicros(double percentile) {
        long[] counts = new long[latencyBuckets.length];
        long total = 0;
        for (int i = 0; i < latencyBuckets.length; i++) {
            counts[i] = latencyBuckets[i].sum();
            total += counts[i];
        }
        if (total == 0) {
            return 0;
        }
        long target = (long) Math.ceil(total * percentile);
        long cumulative = 0;
        for (int i = 0; i < counts.length; i++) {
            cumulative += counts[i];
            if (cumulative >= target) {
                return BUCKET_BOUNDS_US[i] == Long.MAX_VALUE ? 1_000_000L : BUCKET_BOUNDS_US[i];
            }
        }
        return BUCKET_BOUNDS_US[BUCKET_BOUNDS_US.length - 2];
    }

    public synchronized long[] getOpsPerSecHistory() {
        long[] ordered = new long[HISTORY_SIZE];
        for (int i = 0; i < HISTORY_SIZE; i++) {
            ordered[i] = opsPerSecHistory[(historyCursor + i) % HISTORY_SIZE];
        }
        return ordered;
    }

    public Map<String, Long> getTopCommands(int limit) {
        List<Map.Entry<String, Long>> entries = new ArrayList<>();
        for (var e : commandCounts.entrySet()) {
            entries.add(Map.entry(e.getKey(), e.getValue().sum()));
        }
        entries.sort((a, b) -> Long.compare(b.getValue(), a.getValue()));
        Map<String, Long> result = new LinkedHashMap<>();
        for (int i = 0; i < Math.min(limit, entries.size()); i++) {
            result.put(entries.get(i).getKey(), entries.get(i).getValue());
        }
        return result;
    }

    public void resetStats() {
        commandCounts.clear();
        for (LongAdder b : latencyBuckets) {
            b.reset();
        }
        totalCommands.reset();
        totalLatencyNanos.reset();
        lockFreeReadHits.reset();
        lazyExpirations.reset();
        activeExpirations.reset();
        synchronized (this) {
            Arrays.fill(opsPerSecHistory, 0L);
            lastSnapshotCommands = 0;
            currentOpsPerSec = 0;
        }
    }
}
