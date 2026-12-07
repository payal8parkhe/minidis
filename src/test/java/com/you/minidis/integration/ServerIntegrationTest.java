package com.you.minidis.integration;

import com.you.minidis.config.ServerConfig;
import com.you.minidis.server.TcpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class ServerIntegrationTest {

    private TcpServer server;
    private int port;
    private Jedis jedis;

    @BeforeEach
    void setUp() throws Exception {
        ServerConfig config = ServerConfig.forPort(0); // bind to random free port
        server = TcpServer.create(config);
        server.start();
        port = server.getBoundPort();
        jedis = new Jedis("127.0.0.1", port);
    }

    @AfterEach
    void tearDown() {
        if (jedis != null) {
            try {
                jedis.close();
            } catch (Exception ignored) {}
        }
        if (server != null) {
            server.close();
        }
    }

    @Test
    void testBasicJedisCommands() {
        assertEquals("PONG", jedis.ping());
        assertEquals("hello", jedis.echo("hello"));

        assertEquals("OK", jedis.set("k1", "v1"));
        assertEquals("v1", jedis.get("k1"));

        assertTrue(jedis.exists("k1"));
        assertEquals(1, jedis.del("k1"));
        assertNull(jedis.get("k1"));
    }

    @Test
    void testJedisSetNxAndEx() {
        // SET NX
        assertNotNull(jedis.set("lock", "worker1", redis.clients.jedis.params.SetParams.setParams().nx()));
        // Second SET NX fails (returns null in Jedis)
        assertNull(jedis.set("lock", "worker2", redis.clients.jedis.params.SetParams.setParams().nx()));
        assertEquals("worker1", jedis.get("lock"));
    }

    @Test
    void testIncrAndDecr() {
        assertEquals(1, jedis.incr("cnt"));
        assertEquals(2, jedis.incr("cnt"));
        assertEquals(12, jedis.incrBy("cnt", 10));
        assertEquals(11, jedis.decr("cnt"));
    }

    @Test
    void testRawSocketPipeliningAndInlineCommands() throws Exception {
        try (Socket socket = new Socket("127.0.0.1", port);
             OutputStream out = socket.getOutputStream();
             BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {

            // Send inline PING followed by pipelined RESP PING
            String payload = "PING\r\n" + "*1\r\n$4\r\nPING\r\n";
            out.write(payload.getBytes(StandardCharsets.UTF_8));
            out.flush();

            String r1 = reader.readLine();
            assertEquals("+PONG", r1);

            String r2 = reader.readLine();
            assertEquals("+PONG", r2);
        }
    }

    @Test
    void testDualModeCommandsOverTcp() throws Exception {
        try (Socket socket = new Socket("127.0.0.1", port);
             OutputStream out = socket.getOutputStream();
             BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {

            // 1. Mode 1: TTL Lock
            out.write("LOCK.ACQUIRE res1 worker-A 5000\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertEquals("+OK", reader.readLine());

            // Worker B fails to acquire
            out.write("LOCK.ACQUIRE res1 worker-B 5000\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertEquals("$-1", reader.readLine());

            // Worker A releases
            out.write("LOCK.RELEASE res1 worker-A\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertEquals(":1", reader.readLine());

            // 2. Mode 2: Fenced Lease
            out.write("LEASE.ACQUIRE invoice:101 worker-A 5000\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            String tokenReply1 = reader.readLine();
            assertTrue(tokenReply1.startsWith(":"), "Expected integer token: " + tokenReply1);
            long token1 = Long.parseLong(tokenReply1.substring(1));
            assertTrue(token1 > 0);

            // Worker A releases lease
            out.write(("LEASE.RELEASE invoice:101 worker-A " + token1 + "\r\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertEquals(":1", reader.readLine());

            // Worker B acquires -> receives next token
            out.write("LEASE.ACQUIRE invoice:101 worker-B 5000\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            String tokenReply2 = reader.readLine();
            long token2 = Long.parseLong(tokenReply2.substring(1));
            assertTrue(token2 > token1, "Fencing tokens must be strictly monotonic");

            // 3. Protected Resource write with token2
            out.write(("RESOURCE.WRITE invoice:101 " + token2 + " APPROVED\r\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertEquals("+ACCEPTED", reader.readLine());

            // 4. Stale write with token1 -> REJECTED!
            out.write(("RESOURCE.WRITE invoice:101 " + token1 + " REJECTED_STALE\r\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            String rejected = reader.readLine();
            assertTrue(rejected.startsWith("-REJECTED"), "Expected rejection error: " + rejected);
        }
    }
}
