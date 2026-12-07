package com.you.minidis.store;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class StorageEngineTest {

    private Clock.FakeClock fakeClock;
    private StorageEngine storage;

    @BeforeEach
    void setUp() {
        fakeClock = new Clock.FakeClock(1_000_000L);
        storage = new StorageEngine(fakeClock);
    }

    @Test
    void testBasicSetAndGet() {
        storage.set("name", "redis-clone".getBytes(StandardCharsets.UTF_8), null);
        byte[] value = storage.get("name");
        assertNotNull(value);
        assertEquals("redis-clone", new String(value, StandardCharsets.UTF_8));
    }

    @Test
    void testGetNonExistent() {
        assertNull(storage.get("missing"));
        assertFalse(storage.exists("missing"));
    }

    @Test
    void testDelAndExists() {
        storage.set("k1", "v1".getBytes(StandardCharsets.UTF_8), null);
        storage.set("k2", "v2".getBytes(StandardCharsets.UTF_8), null);

        assertTrue(storage.exists("k1"));
        assertEquals(2, storage.exists(List.of("k1", "k2", "k3")));

        int deleted = storage.del(List.of("k1", "missing"));
        assertEquals(1, deleted);
        assertFalse(storage.exists("k1"));
        assertTrue(storage.exists("k2"));
    }

    @Test
    void testSetNxAndXx() {
        // NX on new key succeeds
        boolean res1 = storage.set("lock", "w1".getBytes(StandardCharsets.UTF_8), 10_000L, true, false);
        assertTrue(res1);
        assertEquals("w1", new String(storage.get("lock"), StandardCharsets.UTF_8));

        // NX on existing unexpired key fails
        boolean res2 = storage.set("lock", "w2".getBytes(StandardCharsets.UTF_8), 10_000L, true, false);
        assertFalse(res2);
        assertEquals("w1", new String(storage.get("lock"), StandardCharsets.UTF_8));

        // XX on existing key succeeds
        boolean res3 = storage.set("lock", "w3".getBytes(StandardCharsets.UTF_8), null, false, true);
        assertTrue(res3);
        assertEquals("w3", new String(storage.get("lock"), StandardCharsets.UTF_8));

        // XX on missing key fails
        boolean res4 = storage.set("missing_key", "val".getBytes(StandardCharsets.UTF_8), null, false, true);
        assertFalse(res4);
        assertNull(storage.get("missing_key"));
    }

    @Test
    void testDeterministicExpirationWithFakeClock() {
        storage.set("session", "data".getBytes(StandardCharsets.UTF_8), 1_000_000L + 5000L); // expires in 5s

        assertTrue(storage.exists("session"));
        assertEquals(5, storage.ttl("session"));
        assertEquals(5000, storage.pttl("session"));

        // Advance 4999 ms
        fakeClock.advanceMillis(4999);
        assertTrue(storage.exists("session"));
        assertEquals(1, storage.ttl("session"));
        assertEquals(1, storage.pttl("session"));

        // Advance 2 ms more (now 5001 ms, expired)
        fakeClock.advanceMillis(2);
        assertNull(storage.get("session"), "Expired key must return null on GET");
        assertFalse(storage.exists("session"));
        assertEquals(-2, storage.ttl("session"));
        assertEquals(-2, storage.pttl("session"));
    }

    @Test
    void testAtomicIncrAndOverflow() {
        assertEquals(1, storage.incrBy("counter", 1));
        assertEquals(10, storage.incrBy("counter", 9));
        assertEquals(5, storage.incrBy("counter", -5));

        // Non-numeric value throws NumberFormatException
        storage.set("str", "abc".getBytes(StandardCharsets.UTF_8), null);
        assertThrows(NumberFormatException.class, () -> storage.incrBy("str", 1));

        // Long overflow throws ArithmeticException
        storage.set("overflow", Long.toString(Long.MAX_VALUE).getBytes(StandardCharsets.UTF_8), null);
        assertThrows(ArithmeticException.class, () -> storage.incrBy("overflow", 1));
    }

    @Test
    void testConcurrentIncrStressTest() throws InterruptedException {
        int threads = 50;
        int incrementsPerThread = 1000;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch endGate = new CountDownLatch(threads);
        AtomicInteger errorCount = new AtomicInteger();

        for (int t = 0; t < threads; t++) {
            pool.submit(() -> {
                try {
                    startGate.await();
                    for (int i = 0; i < incrementsPerThread; i++) {
                        storage.incrBy("stress_counter", 1);
                    }
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                } finally {
                    endGate.countDown();
                }
            });
        }

        startGate.countDown();
        endGate.await();
        pool.shutdown();

        assertEquals(0, errorCount.get());
        byte[] counterBytes = storage.get("stress_counter");
        assertNotNull(counterBytes);
        long total = Long.parseLong(new String(counterBytes, StandardCharsets.UTF_8));
        assertEquals(threads * incrementsPerThread, total, "No lost updates under concurrent increments");
    }
}
