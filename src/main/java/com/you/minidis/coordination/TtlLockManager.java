package com.you.minidis.coordination;

import com.you.minidis.store.Clock;
import com.you.minidis.store.StripedLockTable;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Mode 1: Traditional TTL-based Lock Manager (pin-free via StripedLockTable).
 * Provides lightweight, time-bound mutual exclusion with atomic owner verification on release/renewal.
 * Does NOT generate fencing tokens (token is always 0).
 */
public class TtlLockManager implements LockManager {

    public record LockStatus(boolean locked, String owner, long remainingMs) {}

    private record LockEntry(String owner, long expiresAtEpochMs) {
        boolean isExpired(long now) {
            return expiresAtEpochMs <= now;
        }
    }

    private final ConcurrentHashMap<String, LockEntry> locks = new ConcurrentHashMap<>();
    private final StripedLockTable stripeLocks = new StripedLockTable(128);
    private final Clock clock;

    public TtlLockManager(Clock clock) {
        this.clock = Objects.requireNonNull(clock);
    }

    public TtlLockManager() {
        this(Clock.SYSTEM);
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
            LockEntry current = locks.get(resource);
            if (current == null || current.isExpired(now)) {
                locks.put(resource, new LockEntry(owner, expireAt));
                return LockResult.success(owner, 0L, expireAt);
            }
            return LockResult.failed(current.owner(), current.expiresAtEpochMs(), "Resource already locked");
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
            LockEntry current = locks.get(resource);
            if (current != null && !current.isExpired(now) && current.owner().equals(owner)) {
                locks.remove(resource);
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
            LockEntry current = locks.get(resource);
            if (current != null && !current.isExpired(now) && current.owner().equals(owner)) {
                locks.put(resource, new LockEntry(owner, newExpireAt));
                return true;
            }
            return false;
        } finally {
            wl.unlock();
        }
    }

    public boolean isLocked(String resource) {
        long now = clock.nowMillis();
        LockEntry entry = locks.get(resource);
        return entry != null && !entry.isExpired(now);
    }

    public LockStatus status(String resource) {
        long now = clock.nowMillis();
        LockEntry entry = locks.get(resource);
        if (entry == null || entry.isExpired(now)) {
            return new LockStatus(false, null, 0L);
        }
        return new LockStatus(true, entry.owner(), Math.max(0L, entry.expiresAtEpochMs() - now));
    }

    public void clear() {
        locks.clear();
    }
}
