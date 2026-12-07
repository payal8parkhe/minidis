package com.you.minidis.integration;

import com.you.minidis.config.ServerConfig;
import com.you.minidis.server.TcpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Transaction;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.SetParams;
import redis.clients.jedis.resps.Tuple;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies Redis 7 command compatibility across Strings, Keys, Lists, Hashes, Sets,
 * Sorted Sets, WRONGTYPE enforcement, Transactions (MULTI/EXEC/DISCARD), and Server commands
 * using the official Jedis client over live TCP sockets.
 */
class RedisCommandsCompatibilityTest {

    private TcpServer server;
    private int port;
    private Jedis jedis;

    @BeforeEach
    void setUp() throws Exception {
        server = TcpServer.create(ServerConfig.forPort(0));
        server.start();
        port = server.getBoundPort();
        jedis = new Jedis("127.0.0.1", port);
    }

    @AfterEach
    void tearDown() {
        if (jedis != null) {
            try { jedis.close(); } catch (Exception ignored) {}
        }
        if (server != null) {
            server.close();
        }
    }

    @Test
    void testExtendedStringCommandsAndFlags() {
        assertEquals("OK", jedis.set("s1", "hello"));
        assertEquals(11, jedis.append("s1", " world"));
        assertEquals("hello world", jedis.get("s1"));
        assertEquals(11, jedis.strlen("s1"));

        // SET ... GET + KEEPTTL
        assertEquals("OK", jedis.set("expkey", "v1", SetParams.setParams().ex(60)));
        String old = jedis.setGet("expkey", "v2", SetParams.setParams().keepttl());
        assertEquals("v1", old);
        assertEquals("v2", jedis.get("expkey"));
        assertTrue(jedis.ttl("expkey") > 0);

        // SETNX / SETEX / GETDEL / MSET / MGET
        assertEquals(1, jedis.setnx("nxkey", "first"));
        assertEquals(0, jedis.setnx("nxkey", "second"));
        assertEquals("first", jedis.getDel("nxkey"));
        assertNull(jedis.get("nxkey"));

        assertEquals("OK", jedis.mset("m1", "a", "m2", "b"));
        assertEquals(List.of("a", "b"), jedis.mget("m1", "m2"));

        // INCRBY / DECRBY / INCRBYFLOAT
        assertEquals(10, jedis.incrBy("num", 10));
        assertEquals(4, jedis.decrBy("num", 6));
        assertEquals(5.5, jedis.incrByFloat("num", 1.5), 1e-6);

        // Invalid EX 0 rejected like real Redis
        assertThrows(JedisDataException.class, () -> jedis.set("bad", "v", SetParams.setParams().ex(0L)));
    }

    @Test
    void testKeyManagementGlobAndScan() {
        jedis.mset("user:1", "a", "user:2", "b", "order:1", "c");
        assertEquals("string", jedis.type("user:1"));
        assertEquals("none", jedis.type("missing"));

        Set<String> users = jedis.keys("user:*");
        assertEquals(Set.of("user:1", "user:2"), users);

        assertEquals("OK", jedis.rename("order:1", "order:100"));
        assertNull(jedis.get("order:1"));
        assertEquals("c", jedis.get("order:100"));
        assertEquals(0, jedis.renamenx("order:100", "user:1"));

        // EXPIRE + PERSIST
        assertEquals(1, jedis.expire("user:1", 30));
        assertTrue(jedis.ttl("user:1") > 0);
        assertEquals(1, jedis.persist("user:1"));
        assertEquals(-1, jedis.ttl("user:1"));

        // SCAN
        var scanRes = jedis.scan("0");
        assertFalse(scanRes.getResult().isEmpty());
    }

    @Test
    void testListCommandsAndAutoDelete() {
        assertEquals(2, jedis.rpush("jobs", "j1", "j2"));
        assertEquals(3, jedis.lpush("jobs", "j0"));
        assertEquals("list", jedis.type("jobs"));
        assertEquals(3, jedis.llen("jobs"));
        assertEquals(List.of("j0", "j1", "j2"), jedis.lrange("jobs", 0, -1));
        assertEquals("j1", jedis.lindex("jobs", 1));
        assertEquals("j2", jedis.lindex("jobs", -1));

        assertEquals("OK", jedis.lset("jobs", 1, "j1-updated"));
        assertEquals("j0", jedis.lpop("jobs"));
        assertEquals("j2", jedis.rpop("jobs"));
        assertEquals("j1-updated", jedis.lpop("jobs"));
        // Auto-deleted when empty
        assertFalse(jedis.exists("jobs"));
    }

    @Test
    void testHashCommands() {
        assertEquals(2, jedis.hset("u:1", Map.of("name", "Alice", "visits", "5")));
        assertEquals("hash", jedis.type("u:1"));
        assertEquals("Alice", jedis.hget("u:1", "name"));
        assertTrue(jedis.hexists("u:1", "name"));
        assertEquals(8, jedis.hincrBy("u:1", "visits", 3));
        assertEquals(2, jedis.hlen("u:1"));
        assertEquals(List.of("Alice", "8"), jedis.hmget("u:1", "name", "visits"));
        assertEquals(2, jedis.hdel("u:1", "name", "visits"));
        assertFalse(jedis.exists("u:1"));
    }

    @Test
    void testSetCommands() {
        assertEquals(3, jedis.sadd("sA", "a", "b", "c"));
        assertEquals(3, jedis.sadd("sB", "b", "c", "d"));
        assertEquals("set", jedis.type("sA"));
        assertTrue(jedis.sismember("sA", "a"));
        assertEquals(3, jedis.scard("sA"));
        assertEquals(Set.of("b", "c"), jedis.sinter("sA", "sB"));
        assertEquals(Set.of("a", "b", "c", "d"), jedis.sunion("sA", "sB"));
        assertEquals(Set.of("a"), jedis.sdiff("sA", "sB"));
        assertEquals(1, jedis.srem("sA", "a"));
        assertEquals(2, jedis.scard("sA"));
    }

    @Test
    void testSortedSetCommands() {
        assertEquals(3, jedis.zadd("lb", Map.of("alice", 100.0, "bob", 250.0, "charlie", 150.0)));
        assertEquals("zset", jedis.type("lb"));
        assertEquals(3, jedis.zcard("lb"));
        assertEquals(250.0, jedis.zscore("lb", "bob"));
        assertEquals(0L, jedis.zrank("lb", "alice"));
        assertEquals(0L, jedis.zrevrank("lb", "bob"));

        List<String> asc = jedis.zrange("lb", 0, -1);
        assertEquals(List.of("alice", "charlie", "bob"), asc);

        List<Tuple> descWithScores = jedis.zrevrangeWithScores("lb", 0, 1);
        assertEquals(2, descWithScores.size());
        assertEquals("bob", descWithScores.get(0).getElement());
        assertEquals(250.0, descWithScores.get(0).getScore());

        assertEquals(300.0, jedis.zincrby("lb", 200.0, "alice"));
        assertEquals(0L, jedis.zrevrank("lb", "alice"));
        assertEquals(1, jedis.zrem("lb", "charlie"));
        assertEquals(2, jedis.zcard("lb"));
    }

    @Test
    void testWrongTypeErrorMatchesRedis() {
        jedis.lpush("mylist", "item");
        JedisDataException ex = assertThrows(JedisDataException.class, () -> jedis.get("mylist"));
        assertTrue(ex.getMessage().startsWith("WRONGTYPE"), "Expected WRONGTYPE error, got: " + ex.getMessage());

        JedisDataException ex2 = assertThrows(JedisDataException.class, () -> jedis.hset("mylist", "f", "v"));
        assertTrue(ex2.getMessage().startsWith("WRONGTYPE"));
    }

    @Test
    void testTransactionsMultiExecDiscard() {
        Transaction tx = jedis.multi();
        tx.set("tx:a", "10");
        tx.incrBy("tx:a", 5);
        tx.get("tx:a");
        List<Object> results = tx.exec();

        assertEquals(3, results.size());
        assertEquals("OK", results.get(0));
        assertEquals(15L, results.get(1));
        assertEquals("15", results.get(2));

        // DISCARD cancels queued writes
        Transaction tx2 = jedis.multi();
        tx2.set("tx:discarded", "should-not-exist");
        assertEquals("OK", tx2.discard());
        assertNull(jedis.get("tx:discarded"));
    }

    @Test
    void testQuotedInlineCommandAndQuitOverRawSocket() throws Exception {
        try (Socket socket = new Socket("127.0.0.1", port);
             OutputStream out = socket.getOutputStream();
             BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {

            out.write("SET quoteKey \"hello virtual threads\"\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertEquals("+OK", reader.readLine());

            assertEquals("hello virtual threads", jedis.get("quoteKey"));

            out.write("QUIT\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            assertEquals("+OK", reader.readLine());
        }
    }

    @Test
    void testServerIntrospectionAndInfo() {
        jedis.set("k", "v");
        String info = jedis.info();
        assertTrue(info.contains("minidis_engine:pin-free-virtual-threads"));
        assertTrue(info.contains("concurrency_mode:virtual-threads"));
        assertTrue(info.contains("lock_stripes:512"));
        assertTrue(info.contains("db0:keys=1"));
        assertEquals(2, jedis.time().size());
    }
}
