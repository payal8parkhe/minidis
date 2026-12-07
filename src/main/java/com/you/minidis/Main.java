package com.you.minidis;

import com.you.minidis.config.ConcurrencyMode;
import com.you.minidis.config.ServerConfig;
import com.you.minidis.server.TcpServer;
import com.you.minidis.store.SortedSetValue;
import com.you.minidis.store.StorageEngine;
import com.you.minidis.web.LiveStudioServer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

/**
 * Main entry point for Minidis 3.0:
 * Pin-Free Java 21+ Virtual Threads Redis-Compatible In-Memory Engine + Dual-Mode Distributed Locking
 * + Embedded "Minidis Live Studio" Web Showcase.
 */
public class Main {

    public static void main(String[] args) throws IOException {
        int tcpPort = parseIntEnv("MINIDIS_TCP_PORT", ServerConfig.DEFAULT_PORT);
        int httpPort = parseIntEnv("PORT", ServerConfig.DEFAULT_HTTP_PORT);
        ConcurrencyMode mode = ConcurrencyMode.fromString(System.getenv("MINIDIS_MODE"));
        boolean enableHttp = true;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--port", "-p" -> {
                    if (i + 1 < args.length) tcpPort = Integer.parseInt(args[++i]);
                }
                case "--http-port" -> {
                    if (i + 1 < args.length) httpPort = Integer.parseInt(args[++i]);
                }
                case "--mode", "-m" -> {
                    if (i + 1 < args.length) mode = ConcurrencyMode.fromString(args[++i]);
                }
                case "--no-http" -> enableHttp = false;
                default -> {
                    if (i == 0 && args[0].matches("\\d+")) {
                        tcpPort = Integer.parseInt(args[0]);
                    }
                }
            }
        }

        ServerConfig config = ServerConfig.forMode(tcpPort, mode).withHttpPort(enableHttp ? httpPort : -1);
        TcpServer server = TcpServer.create(config);
        server.start();

        LiveStudioServer studio = null;
        if (enableHttp) {
            seedShowcaseData(server.getStorage());
            studio = new LiveStudioServer(server, httpPort);
            studio.start();
        }

        System.out.println("=========================================================================");
        System.out.println(" MINIDIS 3.0 — Pin-Free Java 21+ Virtual Threads Redis Engine");
        System.out.println(" Concurrency Engine : " + config.concurrencyMode().label()
                + " | CPU Cores: " + Runtime.getRuntime().availableProcessors()
                + " | Lock Stripes: " + server.getStorage().stripeCount());
        System.out.println(" RESP2 TCP Server   : 0.0.0.0:" + server.getBoundPort()
                + "  (connect via: redis-cli -p " + server.getBoundPort() + ")");
        if (studio != null) {
            System.out.println(" Live Studio Web UI : http://localhost:" + studio.getBoundPort());
        }
        System.out.println(" Commands Supported : " + server.getRegistry().registeredCommandNames().size()
                + " Redis + Dual-Mode Coordination commands (0 runtime dependencies)");
        System.out.println("=========================================================================");

        final LiveStudioServer studioRef = studio;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down Minidis...");
            if (studioRef != null) studioRef.close();
            server.close();
            System.out.println("Shutdown complete.");
        }));

        // Keep main thread alive (acceptor & HTTP server threads are daemons)
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void seedShowcaseData(StorageEngine s) {
        s.set("minidis:engine", "Java 21+ Virtual Threads (Pin-Free 512-Stripe RWLock)".getBytes(StandardCharsets.UTF_8), null);
        s.set("counter:requests", "42".getBytes(StandardCharsets.UTF_8), null);
        s.set("session:demo", "active_token_expires_in_1h".getBytes(StandardCharsets.UTF_8), s.getClock().nowMillis() + 3_600_000L);
        s.hset("user:1001", List.of(
                Map.entry("name", "Ada Lovelace".getBytes(StandardCharsets.UTF_8)),
                Map.entry("role", "Systems Architect".getBytes(StandardCharsets.UTF_8)),
                Map.entry("score", "9850".getBytes(StandardCharsets.UTF_8))
        ));
        s.rpush("queue:jobs", List.of(
                "invoice:generate".getBytes(StandardCharsets.UTF_8),
                "email:dispatch".getBytes(StandardCharsets.UTF_8),
                "metrics:rollup".getBytes(StandardCharsets.UTF_8)
        ));
        s.sadd("tags:minidis", List.of("virtual-threads", "resp2", "fencing-tokens", "lock-free-reads"));
        s.zadd("leaderboard:global", List.of(
                new SortedSetValue.Entry("alice", 2450),
                new SortedSetValue.Entry("bob", 1980),
                new SortedSetValue.Entry("charlie", 3120),
                new SortedSetValue.Entry("diana", 2890)
        ), false, false, false, false, false);
    }

    private static int parseIntEnv(String key, int fallback) {
        String v = System.getenv(key);
        if (v == null || v.isBlank()) return fallback;
        try {
            return Integer.parseInt(v.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
