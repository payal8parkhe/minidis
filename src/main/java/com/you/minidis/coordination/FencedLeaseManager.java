package com.you.minidis.coordination;

import com.you.minidis.store.Clock;
import com.you.minidis.store.StripedLockTable;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Mode 2: Fenced Lease Manager (pin-free via StripedLockTable).
 * Emits strictly monotonic, increasing 64-bit fencing tokens on every successful acquisition.
 * Protects downstream resources against delayed / paused / zombie workers.
 */
public class FencedLeaseManager implements LockManager {

    public record LeaseStatus(boolean leased, String owner, long fencingToken, long remainingMs) {}

    private record LeaseEntry(String owner, long fencingToken, long expiresAtEpochMs) {
        boolean isExpired(long now) {
            return expiresAtEpochMs <= now;
        }
    }

    private final ConcurrentHashMap<String, LeaseEntry> leases = new ConcurrentHashMap<>();
    private final StripedLockTable stripeLocks = new StripedLockTable(128);
    private final AtomicLong tokenGenerator;
    private final Clock clock;

    public FencedLeaseManager(Clock clock, long initialToken) {
        this.clock = Objects.requireNonNull(clock);
        this.tokenGenerator = new AtomicLong(initialToken);
    }

    public FencedLeaseManager(Clock clock) {
        this(clock, 100L); // starts default token sequence at 101
    }

    public FencedLeaseManager() {
        this(Clock.SYSTEM);
    }

    public long getCurrentTokenSequence() {
        return tokenGenerator.get();
    }

    @Override
    public LockResult acquire(String resource, String owner, long leaseMillis) {
        if (leaseMillis <= 0) {
            return LockResult.failed(null, 0, "Invalid lease duration");
        }

        long now = clock.nowMillis();
        long expireAt = now + leaseMillis;
        ReentrantReadWriteLock.WriteLock wl = stripeLocks.lockFor(resource).writeLock();
        wl.lock();
        try {
            LeaseEntry current = leases.get(resource);
            if (current == null || current.isExpired(now)) {
                long nextToken = tokenGenerator.incrementAndGet();
                leases.put(resource, new LeaseEntry(owner, nextToken, expireAt));
                return LockResult.success(owner, nextToken, expireAt);
            }
            return LockResult.failed(current.owner(), current.expiresAtEpochMs(), "Resource already leased");
        } finally {
            wl.unlock();
        }
    }

    @Override
    public boolean release(String resource, String owner, long token) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = stripeLocks.lockFor(resource).writeLock();
        wl.lock();
        try {
            LeaseEntry current = leases.get(resource);
            if (current != null && !current.isExpired(now) && current.owner().equals(owner) && current.fencingToken() == token) {
                leases.remove(resource);
                return true;
            }
            return false;
        } finally {
            wl.unlock();
        }
    }

    @Override
    public boolean renew(String resource, String owner, long token, long leaseMillis) {
        if (leaseMillis <= 0) {
            return false;
        }

        long now = clock.nowMillis();
        long newExpireAt = now + leaseMillis;
        ReentrantReadWriteLock.WriteLock wl = stripeLocks.lockFor(resource).writeLock();
        wl.lock();
        try {
            LeaseEntry current = leases.get(resource);
            if (current != null && !current.isExpired(now) && current.owner().equals(owner) && current.fencingToken() == token) {
                leases.put(resource, new LeaseEntry(owner, token, newExpireAt));
                return true;
            }
            return false;
        } finally {
            wl.unlock();
        }
    }

    public boolean isLeased(String resource) {
        long now = clock.nowMillis();
        LeaseEntry entry = leases.get(resource);
        return entry != null && !entry.isExpired(now);
    }

    public LeaseStatus status(String resource) {
        long now = clock.nowMillis();
        LeaseEntry entry = leases.get(resource);
        if (entry == null || entry.isExpired(now)) {
            return new LeaseStatus(false, null, 0L, 0L);
        }
        return new LeaseStatus(true, entry.owner(), entry.fencingToken(), Math.max(0L, entry.expiresAtEpochMs() - now));
    }

    public void clear() {
        leases.clear();
    }
}
