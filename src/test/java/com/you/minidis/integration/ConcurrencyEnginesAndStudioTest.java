package com.you.minidis.integration;

import com.you.minidis.benchmark.BenchmarkEngine;
import com.you.minidis.config.ConcurrencyMode;
import com.you.minidis.config.ServerConfig;
import com.you.minidis.server.TcpServer;
import com.you.minidis.web.LiveStudioServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import redis.clients.jedis.Jedis;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies all 3 pluggable concurrency engines (VIRTUAL_THREADS, NIO_EVENT_LOOP, PLATFORM_POOL),
 * the benchmark engine, and the embedded Live Studio HTTP APIs.
 */
class ConcurrencyEnginesAndStudioTest {

    @ParameterizedTest
    @EnumSource(ConcurrencyMode.class)
    void testAllThreeConcurrencyEnginesHandleCommandsAndPipelining(ConcurrencyMode mode) throws Exception {
        ServerConfig cfg = ServerConfig.forMode(0, mode, 8);
        try (TcpServer server = TcpServer.create(cfg)) {
            server.start();
            int port = server.getBoundPort();

            try (Jedis jedis = new Jedis("127.0.0.1", port)) {
                assertEquals("PONG", jedis.ping());
                assertEquals("OK", jedis.set("mode", mode.label()));
                assertEquals(mode.label(), jedis.get("mode"));
                assertEquals(1, jedis.incr("c"));
                assertEquals(2, jedis.lpush("q", "a", "b"));
                assertEquals(List.of("b", "a"), jedis.lrange("q", 0, -1));
            }

            // Verify real multi-client pipelined benchmark succeeds with 0 errors on every engine
            var res = BenchmarkEngine.runAgainstHost(
                    mode.label(), mode.label(), "127.0.0.1", port,
                    BenchmarkEngine.Workload.MIXED, 12, 100, 8);
            assertEquals(0, res.errors(), "Engine " + mode + " should complete with 0 errors");
            assertEquals(1200, res.totalOps());
            assertTrue(res.opsPerSec() > 0);
        }
    }

    @Test
    void testLiveStudioHttpEndpointsAndSimulator() throws Exception {
        ServerConfig cfg = ServerConfig.forMode(0, ConcurrencyMode.VIRTUAL_THREADS);
        try (TcpServer tcp = TcpServer.create(cfg)) {
            tcp.start();
            try (LiveStudioServer studio = new LiveStudioServer(tcp, 0)) {
                studio.start();
                String base = "http://127.0.0.1:" + studio.getBoundPort();
                HttpClient http = HttpClient.newHttpClient();

                // 1. Static HTML UI
                var htmlResp = http.send(HttpRequest.newBuilder(URI.create(base + "/")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, htmlResp.statusCode());
                assertTrue(htmlResp.body().contains("Minidis"));

                // 2. Health check
                var health = http.send(HttpRequest.newBuilder(URI.create(base + "/api/health")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, health.statusCode());
                assertTrue(health.body().contains("\"status\":\"ok\""));

                // 3. Execute command via /api/exec
                var execResp = http.send(HttpRequest.newBuilder(URI.create(base + "/api/exec"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"command\":\"SET studio:test \\\"hello world\\\"\",\"sessionId\":\"t1\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(200, execResp.statusCode());
                assertTrue(execResp.body().contains("\"ok\":true"));
                assertTrue(execResp.body().contains("\"output\":\"OK\""));

                // 4. Stats & Keys endpoints
                var stats = http.send(HttpRequest.newBuilder(URI.create(base + "/api/stats")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, stats.statusCode());
                assertTrue(stats.body().contains("\"mode\":\"virtual-threads\""));

                var keys = http.send(HttpRequest.newBuilder(URI.create(base + "/api/keys")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, keys.statusCode());
                assertTrue(keys.body().contains("studio:test"));

                // 5. Zombie Worker Simulator (both modes!)
                var simTtl = http.send(HttpRequest.newBuilder(URI.create(base + "/api/simulate"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"mode\":\"ttl\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(200, simTtl.statusCode());
                assertTrue(simTtl.body().contains("\"corrupted\":true"));

                var simFenced = http.send(HttpRequest.newBuilder(URI.create(base + "/api/simulate"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"mode\":\"fenced\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(200, simFenced.statusCode());
                assertTrue(simFenced.body().contains("\"corrupted\":false"));

                // 6. Live TCP Virtual Thread connection controls (CONNECT / TRAFFIC / DISCONNECT)
                var connResp = http.send(HttpRequest.newBuilder(URI.create(base + "/api/exec"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"command\":\"CONNECT 25\",\"sessionId\":\"t1\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(200, connResp.statusCode());
                assertTrue(connResp.body().contains("Opened 25 real TCP sockets"));
                assertEquals(25, tcp.getMetrics().getActiveConnections());

                var trafficResp = http.send(HttpRequest.newBuilder(URI.create(base + "/api/exec"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"command\":\"TRAFFIC 5\",\"sessionId\":\"t1\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(200, trafficResp.statusCode());
                assertTrue(trafficResp.body().contains("250 real RESP2 commands"));

                var discResp = http.send(HttpRequest.newBuilder(URI.create(base + "/api/exec"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"command\":\"DISCONNECT\",\"sessionId\":\"t1\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(200, discResp.statusCode());
                assertTrue(discResp.body().contains("Closed 25 TCP connections"));
            }
        }
    }
}
