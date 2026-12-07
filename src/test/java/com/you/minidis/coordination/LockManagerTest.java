package com.you.minidis.coordination;

import com.you.minidis.store.Clock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class LockManagerTest {

    private Clock.FakeClock clock;
    private TtlLockManager ttlManager;
    private FencedLeaseManager fencedManager;
    private ProtectedResourceManager resourceManager;

    @BeforeEach
    void setUp() {
        clock = new Clock.FakeClock(10_000L);
        ttlManager = new TtlLockManager(clock);
        fencedManager = new FencedLeaseManager(clock, 100L); // tokens start at 101
        resourceManager = new ProtectedResourceManager();
    }

    @Test
    void testTtlLockAcquireReleaseAndRenew() {
        // Worker A acquires for 5000 ms
        LockResult res1 = ttlManager.acquire("res1", "worker-A", 5000L);
        assertTrue(res1.acquired());
        assertEquals("worker-A", res1.owner());
        assertEquals(0L, res1.fencingToken()); // TTL lock issues no token

        // Worker B fails to acquire
        LockResult res2 = ttlManager.acquire("res1", "worker-B", 5000L);
        assertFalse(res2.acquired());

        // Worker B cannot release Worker A's lock
        assertFalse(ttlManager.release("res1", "worker-B", 0L));

        // Worker A renews for another 3000 ms
        clock.advanceMillis(4000);
        assertTrue(ttlManager.renew("res1", "worker-A", 0L, 3000L));

        // Advance 2000 ms (original expired, renewed still active)
        clock.advanceMillis(2000);
        assertTrue(ttlManager.isLocked("res1"));

        // Worker A releases
        assertTrue(ttlManager.release("res1", "worker-A", 0L));
        assertFalse(ttlManager.isLocked("res1"));

        // Worker B can now acquire
        assertTrue(ttlManager.acquire("res1", "worker-B", 5000L).acquired());
    }

    @Test
    void testTtlLockAutomaticExpiry() {
        ttlManager.acquire("res", "worker-A", 1000L);
        assertTrue(ttlManager.isLocked("res"));

        clock.advanceMillis(1001);
        assertFalse(ttlManager.isLocked("res"));

        // Worker B can acquire immediately after expiry
        assertTrue(ttlManager.acquire("res", "worker-B", 1000L).acquired());
    }

    @Test
    void testFencedLeaseMonotonicTokens() {
        LockResult r1 = fencedManager.acquire("invoice:1", "worker-A", 2000L);
        assertTrue(r1.acquired());
        assertEquals(101L, r1.fencingToken());

        // Cannot acquire while active
        assertFalse(fencedManager.acquire("invoice:1", "worker-B", 2000L).acquired());

        // Worker A releases
        assertTrue(fencedManager.release("invoice:1", "worker-A", 101L));

        // Worker B acquires -> receives next monotonic token 102
        LockResult r2 = fencedManager.acquire("invoice:1", "worker-B", 2000L);
        assertTrue(r2.acquired());
        assertEquals(102L, r2.fencingToken());
    }

    @Test
    void testFencingTokenPreventsStaleWritesKleppmannHazard() {
        // 1. Worker A acquires token 101
        LockResult leaseA = fencedManager.acquire("shared-storage", "worker-A", 1000L);
        assertTrue(leaseA.acquired());
        assertEquals(101L, leaseA.fencingToken());

        // 2. Worker A pauses (simulated: GC pause, network latency)
        // 3. Time advances 1500 ms -> lease expires!
        clock.advanceMillis(1500);

        // 4. Worker B detects expiry and acquires lease -> gets token 102
        LockResult leaseB = fencedManager.acquire("shared-storage", "worker-B", 2000L);
        assertTrue(leaseB.acquired());
        assertEquals(102L, leaseB.fencingToken());

        // 5. Worker B writes to the protected resource with token 102 -> ACCEPTED
        byte[] dataB = "DATA_FROM_WORKER_B".getBytes(StandardCharsets.UTF_8);
        ProtectedResourceManager.WriteResult writeB = resourceManager.write("shared-storage", 102L, dataB);
        assertTrue(writeB.accepted());
        assertEquals(102L, resourceManager.getHighestAcceptedToken("shared-storage"));

        // 6. Worker A wakes up from pause and attempts write with stale token 101
        byte[] staleDataA = "STALE_DATA_FROM_WORKER_A".getBytes(StandardCharsets.UTF_8);
        ProtectedResourceManager.WriteResult writeA = resourceManager.write("shared-storage", 101L, staleDataA);

        // 7. Protected resource REJECTS Worker A!
        assertFalse(writeA.accepted(), "Protected resource MUST reject stale token");
        assertTrue(writeA.message().contains("REJECTED: Stale token 101"));

        // 8. Assert resource data still contains Worker B's data (no corruption!)
        assertEquals("DATA_FROM_WORKER_B", new String(resourceManager.read("shared-storage"), StandardCharsets.UTF_8));
    }

    @Test
    void testTtlModeFailureScenarioWorkerOverwritesDataWithoutFencing() {
        // Without fencing tokens (plain TTL lock), Worker A acquires lock
        ttlManager.acquire("shared-storage", "worker-A", 1000L);

        // Worker A pauses, lock expires
        clock.advanceMillis(1500);

        // Worker B acquires and writes
        ttlManager.acquire("shared-storage", "worker-B", 2000L);
        resourceManager.unconditionalWrite("shared-storage", "DATA_B".getBytes(StandardCharsets.UTF_8));

        // Worker A wakes up and blindly writes without token verification -> CORRUPTS data!
        resourceManager.unconditionalWrite("shared-storage", "STALE_A".getBytes(StandardCharsets.UTF_8));

        // This demonstrates the failure mode of TTL locking!
        assertEquals("STALE_A", new String(resourceManager.read("shared-storage"), StandardCharsets.UTF_8));
    }
}
