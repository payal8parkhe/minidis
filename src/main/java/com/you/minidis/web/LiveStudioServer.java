package com.you.minidis.web;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.you.minidis.benchmark.BenchmarkEngine;
import com.you.minidis.metrics.ServerMetrics;
import com.you.minidis.protocol.RespEncoder;
import com.you.minidis.protocol.RespParser;
import com.you.minidis.protocol.RespValue;
import com.you.minidis.server.ClientSession;
import com.you.minidis.server.LiveConnectionManager;
import com.you.minidis.server.TcpServer;
import com.you.minidis.simulation.ZombieSimulator;
import com.you.minidis.store.StorageEngine;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

/**
 * Embedded Zero-Dependency HTTP Server powering "Minidis Live Studio" —
 * an interactive cloud-hostable web playground, real-time Virtual Thread telemetry dashboard,
 * live 3-engine benchmark lab, and Kleppmann Zombie Worker simulator.
 *
 * Uses JDK 21's built-in {@link HttpServer} backed by Virtual Threads.
 */
public final class LiveStudioServer implements Closeable {

    private final TcpServer tcpServer;
    private final int httpPort;
    private final String redisCompareHost;
    private final int redisComparePort;

    private final ConcurrentHashMap<String, ClientSession> webSessions = new ConcurrentHashMap<>();
    private final LiveConnectionManager liveConnections = new LiveConnectionManager();
    private final Semaphore benchmarkGate = new Semaphore(1);

    private HttpServer httpServer;
    private ExecutorService httpExecutor;
    private int boundPort;

    public LiveStudioServer(TcpServer tcpServer, int httpPort) {
        this.tcpServer = Objects.requireNonNull(tcpServer);
        this.httpPort = httpPort;
        this.redisCompareHost = System.getenv().getOrDefault("REDIS_COMPARE_HOST", "127.0.0.1");
        int rPort = 6379;
        try {
            String envPort = System.getenv("REDIS_COMPARE_PORT");
            if (envPort != null && !envPort.isBlank()) {
                rPort = Integer.parseInt(envPort.trim());
            }
        } catch (NumberFormatException ignored) {}
        this.redisComparePort = rPort;
    }

    public void start() throws IOException {
        httpServer = HttpServer.create(new InetSocketAddress("0.0.0.0", httpPort), 128);
        this.boundPort = httpServer.getAddress().getPort();
        httpExecutor = Executors.newVirtualThreadPerTaskExecutor();
        httpServer.setExecutor(httpExecutor);

        httpServer.createContext("/", this::handleStatic);
        httpServer.createContext("/api/health", this::handleHealth);
        httpServer.createContext("/api/stats", this::handleStats);
        httpServer.createContext("/api/keys", this::handleKeys);
        httpServer.createContext("/api/exec", this::handleExec);
        httpServer.createContext("/api/benchmark", this::handleBenchmark);
        httpServer.createContext("/api/simulate", this::handleSimulate);

        httpServer.start();
    }

    public int getBoundPort() {
        return boundPort;
    }

    private void handleStatic(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Method not allowed\"}");
            return;
        }
        String path = ex.getRequestURI().getPath();
        String resource;
        String contentType;
        if ("/".equals(path) || "/index.html".equals(path)) {
            resource = "/web/index.html";
            contentType = "text/html; charset=utf-8";
        } else if ("/app.css".equals(path)) {
            resource = "/web/app.css";
            contentType = "text/css; charset=utf-8";
        } else if ("/app.js".equals(path)) {
            resource = "/web/app.js";
            contentType = "application/javascript; charset=utf-8";
        } else {
            sendJson(ex, 404, "{\"error\":\"Not found\"}");
            return;
        }

        try (InputStream is = getClass().getResourceAsStream(resource)) {
            if (is == null) {
                sendJson(ex, 404, "{\"error\":\"Asset missing: " + resource + "\"}");
                return;
            }
            byte[] bytes = is.readAllBytes();
            ex.getResponseHeaders().set("Content-Type", contentType);
            ex.getResponseHeaders().set("Cache-Control", "no-cache");
            ex.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(bytes);
            }
        }
    }

    private void handleHealth(HttpExchange ex) throws IOException {
        String body = "{\"status\":\"ok\",\"tcpPort\":" + tcpServer.getBoundPort()
                + ",\"httpPort\":" + boundPort
                + ",\"mode\":" + JsonUtil.escape(tcpServer.getConfig().concurrencyMode().label()) + "}";
        sendJson(ex, 200, body);
    }

    private void handleStats(HttpExchange ex) throws IOException {
        ServerMetrics m = tcpServer.getMetrics();
        Runtime rt = Runtime.getRuntime();
        double usedMb = (rt.totalMemory() - rt.freeMemory()) / (1024.0 * 1024.0);
        double maxMb = rt.maxMemory() / (1024.0 * 1024.0);
        boolean redisAvailable = BenchmarkEngine.isTargetReachable(redisCompareHost, redisComparePort, 120);

        StringBuilder sb = new StringBuilder(1024);
        sb.append('{');
        sb.append("\"mode\":").append(JsonUtil.escape(tcpServer.getConfig().concurrencyMode().label())).append(',');
        sb.append("\"tcpPort\":").append(tcpServer.getBoundPort()).append(',');
        sb.append("\"httpPort\":").append(boundPort).append(',');
        sb.append("\"javaVersion\":").append(JsonUtil.escape(System.getProperty("java.version"))).append(',');
        sb.append("\"os\":").append(JsonUtil.escape(System.getProperty("os.name") + " " + System.getProperty("os.arch"))).append(',');
        sb.append("\"cpuCores\":").append(rt.availableProcessors()).append(',');
        sb.append("\"uptimeSeconds\":").append(m.uptimeSeconds()).append(',');
        sb.append("\"lockStripes\":").append(tcpServer.getStorage().stripeCount()).append(',');
        sb.append("\"commandCount\":").append(tcpServer.getRegistry().registeredCommandNames().size()).append(',');
        sb.append("\"activeConnections\":").append(m.getActiveConnections()).append(',');
        sb.append("\"peakConnections\":").append(m.getPeakConnections()).append(',');
        sb.append("\"totalConnections\":").append(m.getTotalConnections()).append(',');
        sb.append("\"totalCommands\":").append(m.getTotalCommands()).append(',');
        sb.append("\"currentOpsPerSec\":").append(m.getCurrentOpsPerSec()).append(',');
        sb.append("\"avgLatencyMicros\":").append(String.format(Locale.US, "%.1f", m.getAvgLatencyMicros())).append(',');
        sb.append("\"p50Micros\":").append(m.getPercentileMicros(0.50)).append(',');
        sb.append("\"p95Micros\":").append(m.getPercentileMicros(0.95)).append(',');
        sb.append("\"p99Micros\":").append(m.getPercentileMicros(0.99)).append(',');
        sb.append("\"p999Micros\":").append(m.getPercentileMicros(0.999)).append(',');
        sb.append("\"lockFreeReadHits\":").append(m.getLockFreeReadHits()).append(',');
        sb.append("\"lazyExpirations\":").append(m.getLazyExpirations()).append(',');
        sb.append("\"activeExpirations\":").append(m.getActiveExpirations()).append(',');
        sb.append("\"dbSize\":").append(tcpServer.getStorage().dbsize()).append(',');
        sb.append("\"expiresCount\":").append(tcpServer.getStorage().expiresCount()).append(',');
        sb.append("\"usedMemoryMb\":").append(String.format(Locale.US, "%.1f", usedMb)).append(',');
        sb.append("\"maxMemoryMb\":").append(String.format(Locale.US, "%.1f", maxMb)).append(',');
        sb.append("\"activeJvmThreads\":").append(ManagementFactory.getThreadMXBean().getThreadCount()).append(',');
        sb.append("\"managedClients\":").append(liveConnections.openCount()).append(',');
        sb.append("\"redisCompareAvailable\":").append(redisAvailable).append(',');

        sb.append("\"opsHistory\":[");
        long[] history = m.getOpsPerSecHistory();
        for (int i = 0; i < history.length; i++) {
            if (i > 0) sb.append(',');
            sb.append(history[i]);
        }
        sb.append("],");

        sb.append("\"topCommands\":{");
        int ci = 0;
        for (var e : m.getTopCommands(10).entrySet()) {
            if (ci++ > 0) sb.append(',');
            sb.append(JsonUtil.escape(e.getKey())).append(':').append(e.getValue());
        }
        sb.append("}}");

        sendJson(ex, 200, sb.toString());
    }

    private void handleKeys(HttpExchange ex) throws IOException {
        int limit = 100;
        String query = ex.getRequestURI().getQuery();
        if (query != null && query.startsWith("limit=")) {
            try {
                limit = Math.max(1, Math.min(250, Integer.parseInt(query.substring(6))));
            } catch (NumberFormatException ignored) {}
        }

        List<StorageEngine.KeySnapshot> keys = tcpServer.getStorage().inspectKeys(limit);
        StringBuilder sb = new StringBuilder(512);
        sb.append("{\"total\":").append(tcpServer.getStorage().dbsize()).append(",\"keys\":[");
        for (int i = 0; i < keys.size(); i++) {
            if (i > 0) sb.append(',');
            var k = keys.get(i);
            sb.append('{')
                    .append("\"key\":").append(JsonUtil.escape(k.key())).append(',')
                    .append("\"type\":").append(JsonUtil.escape(k.type())).append(',')
                    .append("\"ttlMs\":").append(k.ttlMs()).append(',')
                    .append("\"size\":").append(k.size()).append(',')
                    .append("\"preview\":").append(JsonUtil.escape(k.preview()))
                    .append('}');
        }
        sb.append("]}");
        sendJson(ex, 200, sb.toString());
    }

    private void handleExec(HttpExchange ex) throws IOException {
        if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Use POST\"}");
            return;
        }
        String rawBody = readRequestBody(ex);
        Map<String, String> req = JsonUtil.parseFlatObject(rawBody);
        String line = req.getOrDefault("command", "").trim();
        String sessionId = req.getOrDefault("sessionId", "default");

        if (line.isEmpty()) {
            sendJson(ex, 400, "{\"error\":\"Empty command\"}");
            return;
        }

        if (webSessions.size() > 500) {
            webSessions.clear();
        }
        ClientSession session = webSessions.computeIfAbsent(sessionId, k -> new ClientSession());

        try {
            List<byte[]> tokens = RespParser.tokenizeInline(line);
            if (tokens.isEmpty()) {
                sendJson(ex, 400, "{\"error\":\"Empty command\"}");
                return;
            }
            String cmdName = new String(tokens.getFirst(), StandardCharsets.UTF_8);
            List<byte[]> args = tokens.size() > 1 ? tokens.subList(1, tokens.size()) : List.of();
            String upperCmd = cmdName.toUpperCase(Locale.ROOT);

            // Built-in console TCP connection pool controls (real TCP sockets -> real server Virtual Threads!)
            if ("CONNECT".equals(upperCmd) || "TRAFFIC".equals(upperCmd) || "DISCONNECT".equals(upperCmd)) {
                handlePoolConsoleCommand(ex, upperCmd, args, session.isInMulti());
                return;
            }

            String wireRequest = visualizeWire(RespEncoder.encodeCommand(tokens));

            long t0 = System.nanoTime();
            RespValue reply;
            synchronized (session) {
                reply = tcpServer.getRegistry().dispatch(tcpServer.getContext(), session, cmdName, args);
            }
            long elapsedMicros = Math.max(1L, (System.nanoTime() - t0) / 1_000L);

            String wireResponse = visualizeWire(RespEncoder.toBytes(reply));
            String formatted = formatReplyForCli(reply, 0);
            boolean isError = reply instanceof RespValue.Error;

            String json = "{"
                    + "\"ok\":" + (!isError) + ","
                    + "\"output\":" + JsonUtil.escape(formatted) + ","
                    + "\"wireRequest\":" + JsonUtil.escape(wireRequest) + ","
                    + "\"wireResponse\":" + JsonUtil.escape(wireResponse) + ","
                    + "\"latencyMicros\":" + elapsedMicros + ","
                    + "\"inMulti\":" + session.isInMulti()
                    + "}";
            sendJson(ex, 200, json);
        } catch (Exception e) {
            sendJson(ex, 200, "{\"ok\":false,\"output\":" + JsonUtil.escape("(error) " + e.getMessage())
                    + ",\"wireRequest\":\"\",\"wireResponse\":\"\",\"latencyMicros\":0,\"inMulti\":" + session.isInMulti() + "}");
        }
    }

    private void handleBenchmark(HttpExchange ex) throws IOException {
        if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Use POST\"}");
            return;
        }
        if (!benchmarkGate.tryAcquire()) {
            sendJson(ex, 429, "{\"error\":\"A benchmark run is already in progress. Please wait a few seconds.\"}");
            return;
        }

        try {
            Map<String, String> req = JsonUtil.parseFlatObject(readRequestBody(ex));
            BenchmarkEngine.Workload workload = BenchmarkEngine.Workload.fromString(req.get("workload"));
            int clients = clampInt(req.get("clients"), 32, 4, 256);
            int ops = clampInt(req.get("opsPerClient"), 400, 50, 2000);
            int pipeline = clampInt(req.get("pipeline"), 16, 1, 64);

            List<BenchmarkEngine.Result> results = BenchmarkEngine.runEngineComparison(
                    workload, clients, ops, pipeline, redisCompareHost, redisComparePort);

            StringBuilder sb = new StringBuilder(1024);
            sb.append("{\"workload\":").append(JsonUtil.escape(workload.code()))
                    .append(",\"workloadDescription\":").append(JsonUtil.escape(workload.description()))
                    .append(",\"cpuCores\":").append(Runtime.getRuntime().availableProcessors())
                    .append(",\"javaVersion\":").append(JsonUtil.escape(System.getProperty("java.version")))
                    .append(",\"results\":[");
            for (int i = 0; i < results.size(); i++) {
                if (i > 0) sb.append(',');
                var r = results.get(i);
                sb.append('{')
                        .append("\"target\":").append(JsonUtil.escape(r.target())).append(',')
                        .append("\"mode\":").append(JsonUtil.escape(r.mode())).append(',')
                        .append("\"workload\":").append(JsonUtil.escape(r.workload())).append(',')
                        .append("\"clients\":").append(r.clients()).append(',')
                        .append("\"opsPerClient\":").append(r.opsPerClient()).append(',')
                        .append("\"pipelineDepth\":").append(r.pipelineDepth()).append(',')
                        .append("\"totalOps\":").append(r.totalOps()).append(',')
                        .append("\"elapsedSeconds\":").append(String.format(Locale.US, "%.3f", r.elapsedSeconds())).append(',')
                        .append("\"opsPerSec\":").append(Math.round(r.opsPerSec())).append(',')
                        .append("\"p50Micros\":").append(r.p50Micros()).append(',')
                        .append("\"p95Micros\":").append(r.p95Micros()).append(',')
                        .append("\"p99Micros\":").append(r.p99Micros()).append(',')
                        .append("\"p999Micros\":").append(r.p999Micros()).append(',')
                        .append("\"errors\":").append(r.errors())
                        .append('}');
            }
            sb.append("]}");
            sendJson(ex, 200, sb.toString());
        } catch (Exception e) {
            sendJson(ex, 500, "{\"error\":" + JsonUtil.escape("Benchmark failed: " + e.getMessage()) + "}");
        } finally {
            benchmarkGate.release();
        }
    }

    private void handleSimulate(HttpExchange ex) throws IOException {
        if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"Use POST\"}");
            return;
        }
        try {
            Map<String, String> req = JsonUtil.parseFlatObject(readRequestBody(ex));
            String mode = req.getOrDefault("mode", "fenced");
            ZombieSimulator.SimulationReport report = "ttl".equalsIgnoreCase(mode)
                    ? ZombieSimulator.runTtlLockHazard("127.0.0.1", tcpServer.getBoundPort())
                    : ZombieSimulator.runFencedLeaseProtection("127.0.0.1", tcpServer.getBoundPort());

            StringBuilder sb = new StringBuilder(1024);
            sb.append('{')
                    .append("\"mode\":").append(JsonUtil.escape(report.mode())).append(',')
                    .append("\"resource\":").append(JsonUtil.escape(report.resource())).append(',')
                    .append("\"corrupted\":").append(report.corrupted()).append(',')
                    .append("\"finalResourceValue\":").append(JsonUtil.escape(report.finalResourceValue())).append(',')
                    .append("\"summary\":").append(JsonUtil.escape(report.summary())).append(',')
                    .append("\"steps\":[");
            for (int i = 0; i < report.steps().size(); i++) {
                if (i > 0) sb.append(',');
                var s = report.steps().get(i);
                sb.append('{')
                        .append("\"stepNumber\":").append(s.stepNumber()).append(',')
                        .append("\"elapsedMs\":").append(s.elapsedMs()).append(',')
                        .append("\"actor\":").append(JsonUtil.escape(s.actor())).append(',')
                        .append("\"action\":").append(JsonUtil.escape(s.action())).append(',')
                        .append("\"command\":").append(JsonUtil.escape(s.command())).append(',')
                        .append("\"response\":").append(JsonUtil.escape(s.response())).append(',')
                        .append("\"severity\":").append(JsonUtil.escape(s.severity()))
                        .append('}');
            }
            sb.append("]}");
            sendJson(ex, 200, sb.toString());
        } catch (Exception e) {
            sendJson(ex, 500, "{\"error\":" + JsonUtil.escape("Simulation failed: " + e.getMessage()) + "}");
        }
    }

    private static String formatReplyForCli(RespValue value, int indent) {
        return switch (value) {
            case RespValue.SimpleString s -> s.value();
            case RespValue.Error e -> "(error) " + e.message();
            case RespValue.IntegerNumber i -> "(integer) " + i.value();
            case RespValue.BulkString b -> "\"" + new String(b.rawBytes(), StandardCharsets.UTF_8) + "\"";
            case RespValue.NullBulkString ignored -> "(nil)";
            case RespValue.NullArray ignored -> "(nil)";
            case RespValue.Array a -> {
                if (a.elements().isEmpty()) yield "(empty array)";
                StringBuilder sb = new StringBuilder();
                String pad = "   ".repeat(indent);
                for (int i = 0; i < a.elements().size(); i++) {
                    if (i > 0) sb.append('\n');
                    sb.append(pad).append(i + 1).append(") ")
                            .append(formatReplyForCli(a.elements().get(i), indent + 1));
                }
                yield sb.toString();
            }
        };
    }

    private static String visualizeWire(byte[] bytes) {
        String s = new String(bytes, StandardCharsets.UTF_8);
        if (s.length() > 300) {
            s = s.substring(0, 300) + "...";
        }
        return s.replace("\r", "\\r").replace("\n", "\\n");
    }

    private static int clampInt(String val, int def, int min, int max) {
        if (val == null || val.isBlank()) return def;
        try {
            return Math.max(min, Math.min(max, Integer.parseInt(val.trim())));
        } catch (NumberFormatException e) {
            return def;
        }
    }

    private static String readRequestBody(HttpExchange ex) throws IOException {
        try (InputStream is = ex.getRequestBody()) {
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static void sendJson(HttpExchange ex, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private void handlePoolConsoleCommand(HttpExchange ex, String cmd, List<byte[]> args, boolean inMulti) throws IOException {
        long t0 = System.nanoTime();
        try {
            int osThreads;
            String out;
            if ("CONNECT".equals(cmd)) {
                int n = args.isEmpty() ? 100 : clampInt(new String(args.getFirst(), StandardCharsets.UTF_8), 100, 1, LiveConnectionManager.MAX_LIVE_CONNECTIONS);
                var sum = liveConnections.openConnections("127.0.0.1", tcpServer.getBoundPort(), n);
                osThreads = ManagementFactory.getThreadMXBean().getThreadCount();
                int activeVt = tcpServer.getMetrics().getActiveConnections();
                if (sum.opened() == 0 && sum.totalOpen() >= LiveConnectionManager.MAX_LIVE_CONNECTIONS) {
                    out = "Already at cap (" + LiveConnectionManager.MAX_LIVE_CONNECTIONS + " live TCP connections). Run DISCONNECT first.";
                } else {
                    out = "Opened " + sum.opened() + " real TCP sockets to 127.0.0.1:" + tcpServer.getBoundPort()
                            + " in " + sum.elapsedMs() + " ms (failed=" + sum.failed() + ")\n"
                            + "Active virtual threads : " + activeVt + " (1 minidis-vt-* thread per client)\n"
                            + "JVM OS platform threads: " + osThreads + " (run INFO or TRAFFIC next)";
                }
            } else if ("TRAFFIC".equals(cmd)) {
                int rounds = args.isEmpty() ? 20 : clampInt(new String(args.getFirst(), StandardCharsets.UTF_8), 20, 1, 200);
                if (liveConnections.openCount() == 0) {
                    out = "No active TCP connections. Run CONNECT 100 first.";
                } else {
                    var sum = liveConnections.runTraffic(rounds);
                    osThreads = ManagementFactory.getThreadMXBean().getThreadCount();
                    out = "Ran " + String.format(Locale.US, "%,d", sum.totalCommands()) + " real RESP2 commands across "
                            + sum.connectionsUsed() + " live virtual threads in " + sum.elapsedMs() + " ms\n"
                            + "Throughput: " + String.format(Locale.US, "%,d", sum.opsPerSec()) + " ops/s"
                            + " | P50: " + sum.p50Micros() + " µs | P99: " + sum.p99Micros() + " µs"
                            + " | OS threads: " + osThreads + " | Errors: " + sum.errors();
                }
            } else {
                int closed = liveConnections.closeAll();
                Thread.sleep(40);
                osThreads = ManagementFactory.getThreadMXBean().getThreadCount();
                out = "Closed " + closed + " TCP connections.\n"
                        + "Active virtual threads : " + tcpServer.getMetrics().getActiveConnections()
                        + " | JVM OS platform threads: " + osThreads;
            }
            long elapsedUs = Math.max(1L, (System.nanoTime() - t0) / 1_000L);
            String wireInfo = "TCP 127.0.0.1:" + tcpServer.getBoundPort() + " (" + tcpServer.getMetrics().getActiveConnections() + " active sockets)";
            String json = "{\"ok\":true,\"output\":" + JsonUtil.escape(out)
                    + ",\"wireRequest\":" + JsonUtil.escape(wireInfo)
                    + ",\"wireResponse\":" + JsonUtil.escape("+OK")
                    + ",\"latencyMicros\":" + elapsedUs
                    + ",\"inMulti\":" + inMulti + "}";
            sendJson(ex, 200, json);
        } catch (Exception e) {
            sendJson(ex, 200, "{\"ok\":false,\"output\":" + JsonUtil.escape("(error) " + e.getMessage())
                    + ",\"wireRequest\":\"\",\"wireResponse\":\"\",\"latencyMicros\":0,\"inMulti\":" + inMulti + "}");
        }
    }

    @Override
    public void close() {
        liveConnections.close();
        if (httpServer != null) {
            httpServer.stop(0);
        }
        if (httpExecutor != null) {
            httpExecutor.shutdownNow();
        }
    }
}
