package com.you.minidis.store;

import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Pin-free striped read-write lock table designed for Java 21+ Virtual Threads.
 *
 * Uses {@link ReentrantReadWriteLock} instead of {@code synchronized} monitors so
 * contended virtual threads unmount cleanly from carrier OS threads (preventing
 * carrier-thread pinning on JDK 21-23) while allowing full multi-core parallelism
 * across independent keys.
 */
public final class StripedLockTable {

    public static final int DEFAULT_STRIPES = 512;

    private final ReentrantReadWriteLock[] stripes;
    private final int mask;

    public StripedLockTable() {
        this(DEFAULT_STRIPES);
    }

    public StripedLockTable(int stripeCount) {
        if (stripeCount <= 0 || (stripeCount & (stripeCount - 1)) != 0) {
            throw new IllegalArgumentException("stripeCount must be a power of 2");
        }
        this.stripes = new ReentrantReadWriteLock[stripeCount];
        for (int i = 0; i < stripeCount; i++) {
            this.stripes[i] = new ReentrantReadWriteLock(false);
        }
        this.mask = stripeCount - 1;
    }

    public int stripeIndex(String key) {
        int h = key.hashCode();
        h ^= (h >>> 16);
        return h & mask;
    }

    public ReentrantReadWriteLock lockFor(String key) {
        return stripes[stripeIndex(key)];
    }

    public ReentrantReadWriteLock lockAt(int index) {
        return stripes[index];
    }

    public int stripeCount() {
        return stripes.length;
    }
}
