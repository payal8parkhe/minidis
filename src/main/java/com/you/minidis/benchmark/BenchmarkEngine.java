package com.you.minidis.benchmark;

import com.you.minidis.config.ConcurrencyMode;
import com.you.minidis.config.ServerConfig;
import com.you.minidis.server.TcpServer;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/**
 * High-precision RESP2 TCP benchmark engine (compatible with both Minidis and Original Redis).
 *
 * Uses per-client thread-local latency arrays (zero client-side lock contention),
 * true RESP2 wire framing, configurable pipelining depth, and full percentile reporting
 * (P50 / P95 / P99 / P99.9).
 */
public final class BenchmarkEngine {

    public enum Workload {
        PING("PING", "Protocol + I/O Baseline"),
        SET("SET", "Write-Heavy Key-Value"),
        GET("GET", "Lock-Free Read-Heavy"),
        MIXED("MIXED", "Realistic 80% GET / 20% SET"),
        INCR("INCR", "Striped Atomic Counters"),
        HASH("HASH", "HSET / HGET Profiles"),
        ZSET("ZSET", "Sorted Set Leaderboard"),
        PERSISTENT_POOL("PERSISTENT_POOL", "Persistent Microservice Connection Pool (C10K Starvation Test)"),
        TTL_LOCK("TTL_LOCK", "Mode 1: TTL Lock Cycle (Minidis)"),
        FENCED_LEASE("FENCED_LEASE", "Mode 2: Fenced Lease Cycle (Minidis)");

        private final String code;
        private final String description;

        Workload(String code, String description) {
            this.code = code;
            this.description = description;
        }

        public String code() { return code; }
        public String description() { return description; }

        public boolean isRedisStandard() {
            return this != TTL_LOCK && this != FENCED_LEASE;
        }

        public static Workload fromString(String s) {
            if (s == null) return MIXED;
            for (Workload w : values()) {
                if (w.code.equalsIgnoreCase(s.trim()) || w.name().equalsIgnoreCase(s.trim())) {
                    return w;
                }
            }
            return MIXED;
        }
    }

    public record Result(
            String target,
            String mode,
            String workload,
            int clients,
            int opsPerClient,
            int pipelineDepth,
            long totalOps,
            double elapsedSeconds,
            double opsPerSec,
            long p50Micros,
            long p95Micros,
            long p99Micros,
            long p999Micros,
            long errors
    ) {}

    private static final byte[] PING_FRAME = "*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final String VALUE_64B = "minidis_virtual_threads_benchmark_payload_0123456789_abcdefghij";

    private BenchmarkEngine() {}

    /**
     * Checks whether an external Redis server (e.g. Docker redis:7-alpine) is reachable.
     */
    public static boolean isTargetReachable(String host, int port, int timeoutMs) {
        if (host == null || host.isBlank() || port <= 0) return false;
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(host, port), timeoutMs);
            s.setSoTimeout(timeoutMs);
            s.getOutputStream().write(PING_FRAME);
            s.getOutputStream().flush();
            String line = readLineRaw(new BufferedInputStream(s.getInputStream()));
            return line != null && line.startsWith("+PONG");
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * Runs a live 3-way (or 4-way if external Redis is available) architectural benchmark
     * comparing Virtual Threads, Single-Thread NIO Event Loop, Platform Thread Pool,
     * and optionally a live Original Redis instance.
     */
    public static List<Result> runEngineComparison(
            Workload workload,
            int clients,
            int opsPerClient,
            int pipelineDepth,
            String optionalRedisHost,
            int optionalRedisPort
    ) throws Exception {
        return runEngineComparison(workload, clients, opsPerClient, pipelineDepth, optionalRedisHost, optionalRedisPort, true);
    }

    public static List<Result> runEngineComparison(
            Workload workload,
            int clients,
            int opsPerClient,
            int pipelineDepth,
            String optionalRedisHost,
            int optionalRedisPort,
            boolean persistentConnections
    ) throws Exception {
        List<Result> results = new ArrayList<>();

        // 1. Minidis - Virtual Threads
        results.add(runAgainstEphemeralServer(
                "Minidis (Virtual Threads)", ConcurrencyMode.VIRTUAL_THREADS,
                workload, clients, opsPerClient, pipelineDepth, persistentConnections));

        // 2. Minidis - Single-Threaded NIO Event Loop (Redis concurrency model on JVM)
        results.add(runAgainstEphemeralServer(
                "Minidis (NIO Event Loop)", ConcurrencyMode.NIO_EVENT_LOOP,
                workload, clients, opsPerClient, pipelineDepth, persistentConnections));

        // 3. Minidis - Platform Thread Pool (bounded OS threads)
        results.add(runAgainstEphemeralServer(
                "Minidis (Platform Pool)", ConcurrencyMode.PLATFORM_POOL,
                workload, clients, opsPerClient, pipelineDepth, persistentConnections));

        // 4. Optional Live Original Redis 7
        if (workload.isRedisStandard() && isTargetReachable(optionalRedisHost, optionalRedisPort, 400)) {
            results.add(runAgainstHost(
                    "Original Redis (Live)", "c-epoll-single-thread",
                    optionalRedisHost, optionalRedisPort,
                    workload, clients, opsPerClient, pipelineDepth, persistentConnections));
        }

        return results;
    }

    public static Result runAgainstEphemeralServer(
            String label,
            ConcurrencyMode mode,
            Workload workload,
            int clients,
            int opsPerClient,
            int pipelineDepth
    ) throws Exception {
        return runAgainstEphemeralServer(label, mode, workload, clients, opsPerClient, pipelineDepth, true);
    }

    public static Result runAgainstEphemeralServer(
            String label,
            ConcurrencyMode mode,
            Workload workload,
            int clients,
            int opsPerClient,
            int pipelineDepth,
            boolean persistentConnections
    ) throws Exception {
        int poolSize = Math.max(4, Math.min(16, Runtime.getRuntime().availableProcessors() * 2));
        ServerConfig cfg = ServerConfig.forMode(0, mode, poolSize);
        try (TcpServer server = TcpServer.create(cfg)) {
            server.start();
            // Short warmup so JIT compiles hot path fairly for every mode
            runAgainstHost(label, mode.label(), "127.0.0.1", server.getBoundPort(),
                    workload, Math.min(clients, poolSize), Math.min(opsPerClient, 100), Math.min(pipelineDepth, 8), false);
            return runAgainstHost(label, mode.label(), "127.0.0.1", server.getBoundPort(),
                    workload, clients, opsPerClient, pipelineDepth, persistentConnections);
        }
    }

    /**
     * Runs a multi-client pipelined RESP2 benchmark against any Redis-compatible TCP endpoint.
     */
    public static Result runAgainstHost(
            String targetLabel,
            String modeLabel,
            String host,
            int port,
            Workload workload,
            int clients,
            int opsPerClient,
            int pipelineDepth
    ) throws Exception {
        return runAgainstHost(targetLabel, modeLabel, host, port, workload, clients, opsPerClient, pipelineDepth, false);
    }

    public static Result runAgainstHost(
            String targetLabel,
            String modeLabel,
            String host,
            int port,
            Workload workload,
            int clients,
            int opsPerClient,
            int pipelineDepth,
            boolean persistentConnections
    ) throws Exception {
        boolean keepAlive = persistentConnections || workload == Workload.PERSISTENT_POOL;
        // Sequential RTT workloads (FENCED_LEASE requires token from reply before release)
        int effectiveOps = (workload == Workload.FENCED_LEASE) ? Math.min(opsPerClient, 250) : opsPerClient;
        int safePipeline = (workload == Workload.FENCED_LEASE) ? 1 : Math.max(1, Math.min(pipelineDepth, effectiveOps));

        // Pre-populate keys for read workloads so GET/MIXED/HASH/PERSISTENT_POOL hit real data
        if (workload == Workload.GET || workload == Workload.MIXED || workload == Workload.HASH || workload == Workload.PERSISTENT_POOL) {
            prepopulate(host, port, workload == Workload.HASH ? Workload.HASH : Workload.GET, Math.min(1000, Math.max(200, clients * 4)));
        }

        int keySpace = Math.min(1000, Math.max(200, clients * 4));
        // IMPORTANT: Use dedicated platform threads for benchmark clients so the load generator
        // NEVER steals ForkJoinPool carrier threads from the Minidis Virtual Thread server!
        ExecutorService clientPool = Executors.newFixedThreadPool(clients, r -> {
            Thread t = new Thread(r, "bench-client");
            t.setDaemon(true);
            return t;
        });
        CountDownLatch readyGate = new CountDownLatch(clients);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch endGate = new CountDownLatch(clients);
        // Realistic persistent Redis pools keep TCP connections open until all peers finish
        CountDownLatch keepAliveBarrier = keepAlive ? new CountDownLatch(clients) : null;

        long[][] perClientLatencies = new long[clients][];
        AtomicLong errorCount = new AtomicLong();
        AtomicLong completedOps = new AtomicLong();

        for (int c = 0; c < clients; c++) {
            final int clientId = c;
            int batches = (effectiveOps + safePipeline - 1) / safePipeline;
            perClientLatencies[c] = new long[batches];

            clientPool.submit(() -> {
                try (Socket socket = new Socket()) {
                    socket.connect(new InetSocketAddress(host, port), 2_000);
                    socket.setTcpNoDelay(true);
                    socket.setSoTimeout(keepAlive ? 1_000 : 10_000);

                    BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), 32 * 1024);
                    BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 32 * 1024);

                    readyGate.countDown();
                    startGate.await();

                    int executed = 0;
                    int batchIdx = 0;
                    long[] lats = perClientLatencies[clientId];

                    while (executed < effectiveOps) {
                        int batchSize = Math.min(safePipeline, effectiveOps - executed);
                        long t0 = System.nanoTime();

                        if (workload == Workload.FENCED_LEASE) {
                            String res = "bench:lease:" + clientId;
                            out.write(respCommand("LEASE.ACQUIRE", res, "w-" + clientId, "5000"));
                            out.flush();
                            String tokenReply = readRespReply(in);
                            long token = (tokenReply != null && tokenReply.startsWith(":"))
                                    ? Long.parseLong(tokenReply.substring(1))
                                    : 0L;
                            out.write(respCommand("LEASE.RELEASE", res, "w-" + clientId, Long.toString(token)));
                            out.flush();
                            readRespReply(in);
                            completedOps.addAndGet(2);
                        } else if (workload == Workload.TTL_LOCK) {
                            for (int i = 0; i < batchSize; i++) {
                                String res = "bench:lock:" + clientId;
                                out.write(respCommand("LOCK.ACQUIRE", res, "w-" + clientId, "5000"));
                                out.write(respCommand("LOCK.RELEASE", res, "w-" + clientId));
                            }
                            out.flush();
                            for (int i = 0; i < batchSize * 2; i++) {
                                readRespReply(in);
                            }
                            completedOps.addAndGet(batchSize * 2L);
                        } else {
                            Workload effectiveW = (workload == Workload.PERSISTENT_POOL) ? Workload.MIXED : workload;
                            for (int i = 0; i < batchSize; i++) {
                                out.write(buildWorkloadCommand(effectiveW, clientId, executed + i, keySpace));
                            }
                            out.flush();
                            for (int i = 0; i < batchSize; i++) {
                                readRespReply(in);
                            }
                            completedOps.addAndGet(batchSize);
                        }

                        long t1 = System.nanoTime();
                        // Per-operation amortized latency in microseconds
                        if (batchIdx < lats.length) {
                            lats[batchIdx++] = Math.max(1L, (t1 - t0) / (1_000L * batchSize));
                        }
                        executed += batchSize;
                    }

                    // Keep persistent socket open until peers finish (matches real Redis client pools)
                    if (keepAliveBarrier != null) {
                        keepAliveBarrier.countDown();
                        keepAliveBarrier.await(1_200, java.util.concurrent.TimeUnit.MILLISECONDS);
                    }
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                    if (keepAliveBarrier != null) {
                        keepAliveBarrier.countDown();
                    }
                } finally {
                    endGate.countDown();
                }
            });
        }

        // Wait until all clients have connected (exclude TCP handshake from benchmark timer)
        readyGate.await();
        long startNanos = System.nanoTime();
        startGate.countDown();
        endGate.await();
        long elapsedNanos = Math.max(1L, System.nanoTime() - startNanos);
        clientPool.shutdown();

        // Merge only recorded (non-zero or completed) latency samples
        int totalSamples = 0;
        for (long[] arr : perClientLatencies) {
            for (long v : arr) {
                if (v > 0) totalSamples++;
            }
        }
        long[] allLatencies = new long[totalSamples];
        int offset = 0;
        for (long[] arr : perClientLatencies) {
            for (long v : arr) {
                if (v > 0) allLatencies[offset++] = v;
            }
        }
        Arrays.sort(allLatencies);

        long totalOps = completedOps.get();
        double elapsedSec = elapsedNanos / 1_000_000_000.0;
        double opsPerSec = totalOps / elapsedSec;

        long p50 = percentile(allLatencies, 0.50);
        long p95 = percentile(allLatencies, 0.95);
        long p99 = percentile(allLatencies, 0.99);
        long p999 = percentile(allLatencies, 0.999);

        return new Result(
                targetLabel, modeLabel, workload.code(),
                clients, effectiveOps, safePipeline,
                totalOps, elapsedSec, opsPerSec,
                p50, p95, p99, p999, errorCount.get()
        );
    }

    private static void prepopulate(String host, int port, Workload workload, int keyCount) throws IOException {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(host, port), 5_000);
            s.setTcpNoDelay(true);
            BufferedOutputStream out = new BufferedOutputStream(s.getOutputStream(), 32 * 1024);
            BufferedInputStream in = new BufferedInputStream(s.getInputStream(), 32 * 1024);

            for (int i = 0; i < keyCount; i++) {
                if (workload == Workload.HASH) {
                    out.write(respCommand("HSET", "bench:hash:" + i, "name", "user-" + i, "score", "100"));
                } else {
                    out.write(respCommand("SET", "bench:key:" + i, VALUE_64B));
                }
            }
            out.flush();
            for (int i = 0; i < keyCount; i++) {
                readRespReply(in);
            }
        }
    }

    private static byte[] buildWorkloadCommand(Workload w, int clientId, int opIdx, int keySpace) {
        int keyId = Math.abs((clientId * 31 + opIdx) % keySpace);
        return switch (w) {
            case PING -> PING_FRAME;
            case SET -> respCommand("SET", "bench:key:" + keyId, VALUE_64B);
            case GET -> respCommand("GET", "bench:key:" + keyId);
            case MIXED -> (opIdx % 5 == 0)
                    ? respCommand("SET", "bench:key:" + keyId, VALUE_64B)
                    : respCommand("GET", "bench:key:" + keyId);
            case INCR -> respCommand("INCR", "bench:cnt:" + (keyId % 64));
            case HASH -> (opIdx % 4 == 0)
                    ? respCommand("HSET", "bench:hash:" + keyId, "score", Integer.toString(opIdx))
                    : respCommand("HGET", "bench:hash:" + keyId, "name");
            case ZSET -> respCommand("ZADD", "bench:lb:" + (clientId % 16), Integer.toString(opIdx % 1000), "player:" + (opIdx % 200));
            default -> PING_FRAME;
        };
    }

    public static byte[] respCommand(String... parts) {
        StringBuilder sb = new StringBuilder(64);
        sb.append('*').append(parts.length).append("\r\n");
        for (String p : parts) {
            byte[] b = p.getBytes(StandardCharsets.UTF_8);
            sb.append('$').append(b.length).append("\r\n").append(p).append("\r\n");
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Reads one complete RESP2 response frame from a buffered stream.
     */
    public static String readRespReply(InputStream in) throws IOException {
        String line = readLineRaw(in);
        if (line == null || line.isEmpty()) {
            throw new EOFException("Unexpected EOF reading RESP reply");
        }
        char type = line.charAt(0);
        return switch (type) {
            case '+', '-', ':' -> line;
            case '$' -> {
                int len = Integer.parseInt(line.substring(1));
                if (len == -1) yield "$-1";
                skipExact(in, len + 2); // payload + CRLF
                yield "$" + len;
            }
            case '*' -> {
                int count = Integer.parseInt(line.substring(1));
                for (int i = 0; i < count; i++) {
                    readRespReply(in);
                }
                yield "*" + count;
            }
            default -> line;
        };
    }

    private static String readLineRaw(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder(32);
        int prev = -1;
        while (true) {
            int b = in.read();
            if (b == -1) {
                return sb.isEmpty() ? null : sb.toString();
            }
            if (prev == '\r' && b == '\n') {
                sb.setLength(sb.length() - 1);
                return sb.toString();
            }
            sb.append((char) b);
            prev = b;
        }
    }

    private static void skipExact(InputStream in, long n) throws IOException {
        long remaining = n;
        while (remaining > 0) {
            long skipped = in.skip(remaining);
            if (skipped <= 0) {
                if (in.read() == -1) throw new EOFException("Unexpected EOF");
                remaining--;
            } else {
                remaining -= skipped;
            }
        }
    }

    private static long percentile(long[] sorted, double p) {
        if (sorted.length == 0) return 0;
        int idx = Math.min(sorted.length - 1, (int) Math.floor(sorted.length * p));
        return sorted[idx];
    }
}
