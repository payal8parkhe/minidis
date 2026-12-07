package com.you.minidis.store;

import com.you.minidis.metrics.ServerMetrics;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * High-performance, multi-core, pin-free in-memory Redis storage engine.
 *
 * <h3>Virtual-Thread Concurrency Architecture</h3>
 * <ul>
 *     <li><b>Lock-Free String Reads:</b> Immutable {@link Entry} instances for {@link DataType#STRING}
 *         are read directly from {@link ConcurrentHashMap#get} with zero locking and zero defensive copies
 *         on the hot path.</li>
 *     <li><b>Pin-Free Striped Read-Write Locks:</b> Mutable data structures ({@code LIST}, {@code HASH},
 *         {@code SET}, {@code ZSET}) and atomic read-modify-write operations ({@code SET NX/XX/GET},
 *         {@code INCR}, {@code DEL}, {@code EXPIRE}, {@code RENAME}) synchronize via a 512-stripe
 *         {@link StripedLockTable} backed by {@link ReentrantReadWriteLock} — NEVER {@code synchronized}
 *         or {@code ConcurrentHashMap.compute()} — ensuring Virtual Threads unmount cleanly from
 *         carrier OS threads under contention.</li>
 *     <li><b>Dual Dictionary + Expiry Index:</b> Just like Redis ({@code dict} + {@code expires}),
 *         volatile keys are tracked in a dedicated {@code expiryIndex} so active expiration only
 *         scans keys that actually carry a TTL.</li>
 * </ul>
 */
public class StorageEngine {

    /**
     * Unified internal value entry. For STRING entries, {@code value} is a {@code byte[]} that is
     * never mutated in-place, making lock-free reads 100% thread-safe.
     */
    private static final class Entry {
        final DataType type;
        final Object value; // byte[] | ArrayDeque<byte[]> | HashMap<String, byte[]> | HashSet<String> | SortedSetValue
        volatile Long expireAtEpochMs;

        Entry(DataType type, Object value, Long expireAtEpochMs) {
            this.type = type;
            this.value = value;
            this.expireAtEpochMs = expireAtEpochMs;
        }

        boolean isExpired(long now) {
            Long exp = this.expireAtEpochMs;
            return exp != null && exp <= now;
        }

        long ttlSeconds(long now) {
            Long exp = this.expireAtEpochMs;
            if (exp == null) return -1;
            if (exp <= now) return -2;
            long diff = exp - now;
            return (diff + 999) / 1000;
        }

        long pttlMillis(long now) {
            Long exp = this.expireAtEpochMs;
            if (exp == null) return -1;
            if (exp <= now) return -2;
            return exp - now;
        }
    }

    public record SetResult(boolean written, byte[] previousValue) {}

    public record ScanResult(long nextCursor, List<String> keys) {}

    public record KeySnapshot(String key, String type, long ttlMs, int size, String preview) {}

    private final ConcurrentHashMap<String, Entry> dataMap = new ConcurrentHashMap<>(1024, 0.75f, 64);
    private final ConcurrentHashMap<String, Long> expiryIndex = new ConcurrentHashMap<>(256, 0.75f, 32);
    private final StripedLockTable locks = new StripedLockTable(StripedLockTable.DEFAULT_STRIPES);
    private final Clock clock;
    private final ServerMetrics metrics;

    public StorageEngine(Clock clock, ServerMetrics metrics) {
        this.clock = Objects.requireNonNull(clock);
        this.metrics = metrics;
    }

    public StorageEngine(Clock clock) {
        this(clock, null);
    }

    public StorageEngine() {
        this(Clock.SYSTEM, null);
    }

    public Clock getClock() {
        return clock;
    }

    public int stripeCount() {
        return locks.stripeCount();
    }

    // =========================================================================
    // STRING OPERATIONS
    // =========================================================================

    /**
     * Standard SET key value with optional absolute expiration timestamp (epoch ms).
     */
    public void set(String key, byte[] value, Long expireAtEpochMs) {
        byte[] safe = (value == null) ? new byte[0] : value;
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            putEntry(key, new Entry(DataType.STRING, safe, expireAtEpochMs));
        } finally {
            wl.unlock();
        }
    }

    /**
     * Conditional SET (NX / XX / duration in ms).
     */
    public boolean set(String key, byte[] value, Long expireDurationMs, boolean nx, boolean xx) {
        long now = clock.nowMillis();
        Long expireAt = (expireDurationMs != null) ? (now + expireDurationMs) : null;
        return setAdvanced(key, value, expireAt, false, nx, xx, false).written();
    }

    /**
     * Full Redis 7 SET semantics supporting NX, XX, EX/PX/EXAT/PXAT, KEEPTTL, and GET.
     */
    public SetResult setAdvanced(
            String key,
            byte[] value,
            Long expireAtEpochMs,
            boolean keepTtl,
            boolean nx,
            boolean xx,
            boolean returnOld
    ) {
        long now = clock.nowMillis();
        byte[] safe = (value == null) ? new byte[0] : value;
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry current = getActiveEntryLocked(key, now);
            byte[] oldVal = null;
            if (returnOld && current != null) {
                if (current.type != DataType.STRING) {
                    throw new WrongTypeException();
                }
                oldVal = (byte[]) current.value;
            }

            boolean exists = (current != null);
            if (nx && exists) {
                return new SetResult(false, oldVal);
            }
            if (xx && !exists) {
                return new SetResult(false, oldVal);
            }

            Long finalExpireAt = keepTtl ? (exists ? current.expireAtEpochMs : null) : expireAtEpochMs;
            putEntry(key, new Entry(DataType.STRING, safe, finalExpireAt));
            return new SetResult(true, oldVal);
        } finally {
            wl.unlock();
        }
    }

    /**
     * Lock-free fast-path GET for String keys with lazy expiration cleanup.
     */
    public byte[] get(String key) {
        long now = clock.nowMillis();
        Entry current = dataMap.get(key);
        if (current == null) {
            if (metrics != null) metrics.recordLockFreeRead();
            return null;
        }
        if (current.isExpired(now)) {
            lazyDeleteIfExpired(key, now);
            return null;
        }
        if (current.type != DataType.STRING) {
            throw new WrongTypeException();
        }
        if (metrics != null) metrics.recordLockFreeRead();
        return (byte[]) current.value;
    }

    public byte[] getDel(String key) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry current = getActiveEntryLocked(key, now);
            if (current == null) return null;
            if (current.type != DataType.STRING) {
                throw new WrongTypeException();
            }
            removeEntry(key);
            return (byte[]) current.value;
        } finally {
            wl.unlock();
        }
    }

    public byte[] getSet(String key, byte[] newValue) {
        return setAdvanced(key, newValue, null, false, false, false, true).previousValue();
    }

    public List<byte[]> mget(List<String> keys) {
        long now = clock.nowMillis();
        List<byte[]> results = new ArrayList<>(keys.size());
        for (String key : keys) {
            Entry current = dataMap.get(key);
            if (current == null) {
                results.add(null);
            } else if (current.isExpired(now)) {
                lazyDeleteIfExpired(key, now);
                results.add(null);
            } else if (current.type != DataType.STRING) {
                // In Redis, MGET returns nil for keys holding non-string types
                results.add(null);
            } else {
                if (metrics != null) metrics.recordLockFreeRead();
                results.add((byte[]) current.value);
            }
        }
        return results;
    }

    public void mset(List<Map.Entry<String, byte[]>> pairs) {
        for (var pair : pairs) {
            set(pair.getKey(), pair.getValue(), null);
        }
    }

    public int append(String key, byte[] suffix) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry current = getActiveEntryLocked(key, now);
            if (current == null) {
                byte[] copy = suffix.clone();
                putEntry(key, new Entry(DataType.STRING, copy, null));
                return copy.length;
            }
            if (current.type != DataType.STRING) {
                throw new WrongTypeException();
            }
            byte[] existing = (byte[]) current.value;
            byte[] combined = new byte[existing.length + suffix.length];
            System.arraycopy(existing, 0, combined, 0, existing.length);
            System.arraycopy(suffix, 0, combined, existing.length, suffix.length);
            putEntry(key, new Entry(DataType.STRING, combined, current.expireAtEpochMs));
            return combined.length;
        } finally {
            wl.unlock();
        }
    }

    public int strlen(String key) {
        byte[] val = get(key);
        return val == null ? 0 : val.length;
    }

    /**
     * Atomic INCRBY / DECRBY preserving existing TTL.
     */
    public long incrBy(String key, long delta) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry current = getActiveEntryLocked(key, now);
            long currentVal = 0;
            Long expireAt = null;

            if (current != null) {
                if (current.type != DataType.STRING) {
                    throw new WrongTypeException();
                }
                expireAt = current.expireAtEpochMs;
                currentVal = parseStrictLong((byte[]) current.value);
            }

            long newVal = Math.addExact(currentVal, delta);
            byte[] newBytes = Long.toString(newVal).getBytes(StandardCharsets.US_ASCII);
            putEntry(key, new Entry(DataType.STRING, newBytes, expireAt));
            return newVal;
        } finally {
            wl.unlock();
        }
    }

    /**
     * Atomic INCRBYFLOAT preserving existing TTL.
     */
    public String incrByFloat(String key, double delta) {
        if (Double.isNaN(delta) || Double.isInfinite(delta)) {
            throw new ArithmeticException("increment would produce NaN or Infinity");
        }
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry current = getActiveEntryLocked(key, now);
            double currentVal = 0.0;
            Long expireAt = null;
            if (current != null) {
                if (current.type != DataType.STRING) {
                    throw new WrongTypeException();
                }
                expireAt = current.expireAtEpochMs;
                String s = new String((byte[]) current.value, StandardCharsets.US_ASCII);
                if (s.isEmpty() || Character.isWhitespace(s.charAt(0)) || Character.isWhitespace(s.charAt(s.length() - 1))) {
                    throw new NumberFormatException("not a valid float");
                }
                currentVal = Double.parseDouble(s);
                if (Double.isNaN(currentVal) || Double.isInfinite(currentVal)) {
                    throw new NumberFormatException("not a valid float");
                }
            }
            double result = currentVal + delta;
            if (Double.isNaN(result) || Double.isInfinite(result)) {
                throw new ArithmeticException("increment would produce NaN or Infinity");
            }
            String formatted = formatRedisFloat(result);
            putEntry(key, new Entry(DataType.STRING, formatted.getBytes(StandardCharsets.US_ASCII), expireAt));
            return formatted;
        } finally {
            wl.unlock();
        }
    }

    // =========================================================================
    // GENERIC KEY & EXPIRATION OPERATIONS
    // =========================================================================

    public boolean exists(String key) {
        long now = clock.nowMillis();
        Entry current = dataMap.get(key);
        if (current == null) {
            return false;
        }
        if (current.isExpired(now)) {
            lazyDeleteIfExpired(key, now);
            return false;
        }
        return true;
    }

    public int exists(List<String> keys) {
        int count = 0;
        for (String key : keys) {
            if (exists(key)) {
                count++;
            }
        }
        return count;
    }

    public int del(List<String> keys) {
        int removed = 0;
        long now = clock.nowMillis();
        for (String key : keys) {
            ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
            wl.lock();
            try {
                Entry current = dataMap.remove(key);
                expiryIndex.remove(key);
                if (current != null && !current.isExpired(now)) {
                    removed++;
                }
            } finally {
                wl.unlock();
            }
        }
        return removed;
    }

    public boolean expire(String key, long seconds) {
        return pexpire(key, seconds * 1000L);
    }

    public boolean pexpire(String key, long millis) {
        long now = clock.nowMillis();
        long expireAt = (millis <= 0) ? now : (now + millis);
        return pexpireAtAdvanced(key, expireAt, false, false, false, false);
    }

    public boolean expireAt(String key, long epochSeconds) {
        return pexpireAtAdvanced(key, epochSeconds * 1000L, false, false, false, false);
    }

    public boolean pexpireAt(String key, long epochMillis) {
        return pexpireAtAdvanced(key, epochMillis, false, false, false, false);
    }

    /**
     * Full Redis 7 EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT with NX | XX | GT | LT modifiers.
     */
    public boolean pexpireAtAdvanced(String key, long expireAtEpochMs, boolean nx, boolean xx, boolean gt, boolean lt) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry current = getActiveEntryLocked(key, now);
            if (current == null) {
                return false;
            }
            Long existingExp = current.expireAtEpochMs;
            if (nx && existingExp != null) return false;
            if (xx && existingExp == null) return false;
            if (gt && (existingExp == null || expireAtEpochMs <= existingExp)) return false;
            if (lt && existingExp != null && expireAtEpochMs >= existingExp) return false;

            if (expireAtEpochMs <= now) {
                removeEntry(key);
                return true;
            }

            current.expireAtEpochMs = expireAtEpochMs;
            expiryIndex.put(key, expireAtEpochMs);
            return true;
        } finally {
            wl.unlock();
        }
    }

    public boolean persist(String key) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry current = getActiveEntryLocked(key, now);
            if (current == null || current.expireAtEpochMs == null) {
                return false;
            }
            current.expireAtEpochMs = null;
            expiryIndex.remove(key);
            return true;
        } finally {
            wl.unlock();
        }
    }

    public long ttl(String key) {
        long now = clock.nowMillis();
        Entry current = dataMap.get(key);
        if (current == null || current.isExpired(now)) {
            if (current != null) lazyDeleteIfExpired(key, now);
            return -2;
        }
        return current.ttlSeconds(now);
    }

    public long pttl(String key) {
        long now = clock.nowMillis();
        Entry current = dataMap.get(key);
        if (current == null || current.isExpired(now)) {
            if (current != null) lazyDeleteIfExpired(key, now);
            return -2;
        }
        return current.pttlMillis(now);
    }

    public DataType type(String key) {
        long now = clock.nowMillis();
        Entry current = dataMap.get(key);
        if (current == null) return null;
        if (current.isExpired(now)) {
            lazyDeleteIfExpired(key, now);
            return null;
        }
        return current.type;
    }

    public List<String> keys(String pattern) {
        long now = clock.nowMillis();
        List<String> matched = new ArrayList<>();
        for (Map.Entry<String, Entry> e : dataMap.entrySet()) {
            if (e.getValue().isExpired(now)) {
                lazyDeleteIfExpired(e.getKey(), now);
                continue;
            }
            if (GlobMatcher.matches(pattern, e.getKey())) {
                matched.add(e.getKey());
            }
        }
        return matched;
    }

    public ScanResult scan(long cursor, String pattern, int count) {
        int safeCount = Math.max(1, count);
        List<String> all = keys(pattern == null ? "*" : pattern);
        Collections.sort(all);
        int start = (int) Math.max(0, cursor);
        if (start >= all.size()) {
            return new ScanResult(0, List.of());
        }
        int end = Math.min(all.size(), start + safeCount);
        long nextCursor = (end >= all.size()) ? 0L : end;
        return new ScanResult(nextCursor, new ArrayList<>(all.subList(start, end)));
    }

    /**
     * Deadlock-free atomic RENAME / RENAMENX using deterministic ascending stripe lock order.
     */
    public boolean rename(String src, String dst, boolean nx) {
        long now = clock.nowMillis();
        int s1 = locks.stripeIndex(src);
        int s2 = locks.stripeIndex(dst);
        int first = Math.min(s1, s2);
        int second = Math.max(s1, s2);

        ReentrantReadWriteLock.WriteLock lock1 = locks.lockAt(first).writeLock();
        ReentrantReadWriteLock.WriteLock lock2 = (first == second) ? null : locks.lockAt(second).writeLock();

        lock1.lock();
        if (lock2 != null) lock2.lock();
        try {
            Entry srcEntry = getActiveEntryLocked(src, now);
            if (srcEntry == null) {
                throw new NoSuchElementException("ERR no such key");
            }
            if (src.equals(dst)) {
                return !nx;
            }
            if (nx && getActiveEntryLocked(dst, now) != null) {
                return false;
            }
            removeEntry(src);
            putEntry(dst, srcEntry);
            return true;
        } finally {
            if (lock2 != null) lock2.unlock();
            lock1.unlock();
        }
    }

    public String randomKey() {
        long now = clock.nowMillis();
        List<String> active = new ArrayList<>();
        for (Map.Entry<String, Entry> e : dataMap.entrySet()) {
            if (!e.getValue().isExpired(now)) {
                active.add(e.getKey());
            }
        }
        if (active.isEmpty()) return null;
        return active.get(ThreadLocalRandom.current().nextInt(active.size()));
    }

    public int dbsize() {
        long now = clock.nowMillis();
        int count = 0;
        for (Map.Entry<String, Entry> entry : dataMap.entrySet()) {
            if (!entry.getValue().isExpired(now)) {
                count++;
            }
        }
        return count;
    }

    public int expiresCount() {
        long now = clock.nowMillis();
        int count = 0;
        for (Long exp : expiryIndex.values()) {
            if (exp > now) count++;
        }
        return count;
    }

    public void flushAll() {
        dataMap.clear();
        expiryIndex.clear();
    }

    /**
     * Redis-style adaptive active expiration cycle over the dedicated {@code expiryIndex}.
     * Repeats sampling if >25% of inspected volatile keys were expired, bounded by a 2ms CPU budget.
     */
    public int activeExpireCycle(int sampleSize) {
        if (expiryIndex.isEmpty()) {
            return 0;
        }
        long startNanos = System.nanoTime();
        long budgetNanos = 2_000_000L; // 2ms max per cycle
        int totalExpired = 0;

        while (true) {
            long now = clock.nowMillis();
            int checked = 0;
            int expiredThisRound = 0;

            for (Map.Entry<String, Long> e : expiryIndex.entrySet()) {
                if (checked >= sampleSize) break;
                checked++;
                if (e.getValue() <= now) {
                    if (lazyDeleteIfExpired(e.getKey(), now)) {
                        expiredThisRound++;
                        totalExpired++;
                    }
                }
            }

            if (checked == 0 || expiredThisRound * 4 <= checked) {
                break; // <= 25% expired: done
            }
            if (System.nanoTime() - startNanos >= budgetNanos) {
                break;
            }
        }

        if (metrics != null && totalExpired > 0) {
            metrics.recordActiveExpirations(totalExpired);
        }
        return totalExpired;
    }

    // =========================================================================
    // LIST OPERATIONS
    // =========================================================================

    @SuppressWarnings("unchecked")
    public int lpush(String key, List<byte[]> values) {
        return pushList(key, values, true);
    }

    @SuppressWarnings("unchecked")
    public int rpush(String key, List<byte[]> values) {
        return pushList(key, values, false);
    }

    @SuppressWarnings("unchecked")
    private int pushList(String key, List<byte[]> values, boolean left) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            ArrayDeque<byte[]> list;
            if (entry == null) {
                list = new ArrayDeque<>(values.size());
                putEntry(key, new Entry(DataType.LIST, list, null));
            } else if (entry.type != DataType.LIST) {
                throw new WrongTypeException();
            } else {
                list = (ArrayDeque<byte[]>) entry.value;
            }
            for (byte[] v : values) {
                if (left) list.addFirst(v.clone());
                else list.addLast(v.clone());
            }
            return list.size();
        } finally {
            wl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public List<byte[]> lpop(String key, int count) {
        return popList(key, count, true);
    }

    @SuppressWarnings("unchecked")
    public List<byte[]> rpop(String key, int count) {
        return popList(key, count, false);
    }

    @SuppressWarnings("unchecked")
    private List<byte[]> popList(String key, int count, boolean left) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            if (entry == null) return null;
            if (entry.type != DataType.LIST) throw new WrongTypeException();

            ArrayDeque<byte[]> list = (ArrayDeque<byte[]>) entry.value;
            int n = Math.min(Math.max(0, count), list.size());
            List<byte[]> popped = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                popped.add(left ? list.pollFirst() : list.pollLast());
            }
            if (list.isEmpty()) {
                removeEntry(key);
            }
            return popped;
        } finally {
            wl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public List<byte[]> lrange(String key, int start, int stop) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return List.of();
            if (entry.type != DataType.LIST) throw new WrongTypeException();

            ArrayDeque<byte[]> list = (ArrayDeque<byte[]>) entry.value;
            int size = list.size();
            if (size == 0) return List.of();
            if (start < 0) start = size + start;
            if (stop < 0) stop = size + stop;
            if (start < 0) start = 0;
            if (stop >= size) stop = size - 1;
            if (start > stop || start >= size) return List.of();

            List<byte[]> result = new ArrayList<>(stop - start + 1);
            int idx = 0;
            for (byte[] elem : list) {
                if (idx > stop) break;
                if (idx >= start) result.add(elem);
                idx++;
            }
            return result;
        } finally {
            rl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public int llen(String key) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return 0;
            if (entry.type != DataType.LIST) throw new WrongTypeException();
            return ((ArrayDeque<byte[]>) entry.value).size();
        } finally {
            rl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public byte[] lindex(String key, int index) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return null;
            if (entry.type != DataType.LIST) throw new WrongTypeException();

            ArrayDeque<byte[]> list = (ArrayDeque<byte[]>) entry.value;
            int size = list.size();
            if (index < 0) index = size + index;
            if (index < 0 || index >= size) return null;
            int i = 0;
            for (byte[] elem : list) {
                if (i == index) return elem;
                i++;
            }
            return null;
        } finally {
            rl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public void lset(String key, int index, byte[] value) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            if (entry == null) throw new NoSuchElementException("ERR no such key");
            if (entry.type != DataType.LIST) throw new WrongTypeException();

            ArrayDeque<byte[]> list = (ArrayDeque<byte[]>) entry.value;
            int size = list.size();
            if (index < 0) index = size + index;
            if (index < 0 || index >= size) {
                throw new IndexOutOfBoundsException("ERR index out of range");
            }
            List<byte[]> temp = new ArrayList<>(list);
            temp.set(index, value.clone());
            list.clear();
            list.addAll(temp);
        } finally {
            wl.unlock();
        }
    }

    // =========================================================================
    // HASH OPERATIONS
    // =========================================================================

    @SuppressWarnings("unchecked")
    public int hset(String key, List<Map.Entry<String, byte[]>> fieldValues) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            Map<String, byte[]> map;
            if (entry == null) {
                map = new LinkedHashMap<>();
                putEntry(key, new Entry(DataType.HASH, map, null));
            } else if (entry.type != DataType.HASH) {
                throw new WrongTypeException();
            } else {
                map = (Map<String, byte[]>) entry.value;
            }
            int added = 0;
            for (var fv : fieldValues) {
                if (map.put(fv.getKey(), fv.getValue().clone()) == null) {
                    added++;
                }
            }
            return added;
        } finally {
            wl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public byte[] hget(String key, String field) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return null;
            if (entry.type != DataType.HASH) throw new WrongTypeException();
            return ((Map<String, byte[]>) entry.value).get(field);
        } finally {
            rl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public List<byte[]> hmget(String key, List<String> fields) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) {
                return Collections.nCopies(fields.size(), null);
            }
            if (entry.type != DataType.HASH) throw new WrongTypeException();
            Map<String, byte[]> map = (Map<String, byte[]>) entry.value;
            List<byte[]> res = new ArrayList<>(fields.size());
            for (String f : fields) {
                res.add(map.get(f));
            }
            return res;
        } finally {
            rl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public int hdel(String key, List<String> fields) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            if (entry == null) return 0;
            if (entry.type != DataType.HASH) throw new WrongTypeException();
            Map<String, byte[]> map = (Map<String, byte[]>) entry.value;
            int removed = 0;
            for (String f : fields) {
                if (map.remove(f) != null) removed++;
            }
            if (map.isEmpty()) removeEntry(key);
            return removed;
        } finally {
            wl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public boolean hexists(String key, String field) {
        return hget(key, field) != null;
    }

    @SuppressWarnings("unchecked")
    public Map<String, byte[]> hgetAll(String key) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return Map.of();
            if (entry.type != DataType.HASH) throw new WrongTypeException();
            return new LinkedHashMap<>((Map<String, byte[]>) entry.value);
        } finally {
            rl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public int hlen(String key) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return 0;
            if (entry.type != DataType.HASH) throw new WrongTypeException();
            return ((Map<String, byte[]>) entry.value).size();
        } finally {
            rl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public long hincrBy(String key, String field, long delta) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            Map<String, byte[]> map;
            if (entry == null) {
                map = new LinkedHashMap<>();
                putEntry(key, new Entry(DataType.HASH, map, null));
            } else if (entry.type != DataType.HASH) {
                throw new WrongTypeException();
            } else {
                map = (Map<String, byte[]>) entry.value;
            }
            byte[] existing = map.get(field);
            long cur = existing == null ? 0L : parseStrictLong(existing);
            long next = Math.addExact(cur, delta);
            map.put(field, Long.toString(next).getBytes(StandardCharsets.US_ASCII));
            return next;
        } finally {
            wl.unlock();
        }
    }

    // =========================================================================
    // SET OPERATIONS
    // =========================================================================

    @SuppressWarnings("unchecked")
    public int sadd(String key, List<String> members) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            Set<String> set;
            if (entry == null) {
                set = new LinkedHashSet<>();
                putEntry(key, new Entry(DataType.SET, set, null));
            } else if (entry.type != DataType.SET) {
                throw new WrongTypeException();
            } else {
                set = (Set<String>) entry.value;
            }
            int added = 0;
            for (String m : members) {
                if (set.add(m)) added++;
            }
            return added;
        } finally {
            wl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public int srem(String key, List<String> members) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            if (entry == null) return 0;
            if (entry.type != DataType.SET) throw new WrongTypeException();
            Set<String> set = (Set<String>) entry.value;
            int removed = 0;
            for (String m : members) {
                if (set.remove(m)) removed++;
            }
            if (set.isEmpty()) removeEntry(key);
            return removed;
        } finally {
            wl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public boolean sismember(String key, String member) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return false;
            if (entry.type != DataType.SET) throw new WrongTypeException();
            return ((Set<String>) entry.value).contains(member);
        } finally {
            rl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public Set<String> smembers(String key) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return Set.of();
            if (entry.type != DataType.SET) throw new WrongTypeException();
            return new LinkedHashSet<>((Set<String>) entry.value);
        } finally {
            rl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public int scard(String key) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return 0;
            if (entry.type != DataType.SET) throw new WrongTypeException();
            return ((Set<String>) entry.value).size();
        } finally {
            rl.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    public List<String> spop(String key, int count) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            if (entry == null) return List.of();
            if (entry.type != DataType.SET) throw new WrongTypeException();
            Set<String> set = (Set<String>) entry.value;
            int n = Math.min(Math.max(0, count), set.size());
            List<String> popped = new ArrayList<>(n);
            Iterator<String> it = set.iterator();
            while (it.hasNext() && popped.size() < n) {
                popped.add(it.next());
                it.remove();
            }
            if (set.isEmpty()) removeEntry(key);
            return popped;
        } finally {
            wl.unlock();
        }
    }

    public Set<String> sinter(List<String> keys) {
        if (keys.isEmpty()) return Set.of();
        Set<String> result = new LinkedHashSet<>(smembers(keys.getFirst()));
        for (int i = 1; i < keys.size() && !result.isEmpty(); i++) {
            result.retainAll(smembers(keys.get(i)));
        }
        return result;
    }

    public Set<String> sunion(List<String> keys) {
        Set<String> result = new LinkedHashSet<>();
        for (String k : keys) {
            result.addAll(smembers(k));
        }
        return result;
    }

    public Set<String> sdiff(List<String> keys) {
        if (keys.isEmpty()) return Set.of();
        Set<String> result = new LinkedHashSet<>(smembers(keys.getFirst()));
        for (int i = 1; i < keys.size() && !result.isEmpty(); i++) {
            result.removeAll(smembers(keys.get(i)));
        }
        return result;
    }

    // =========================================================================
    // SORTED SET (ZSET) OPERATIONS
    // =========================================================================

    public int zadd(String key, List<SortedSetValue.Entry> entries, boolean nx, boolean xx, boolean gt, boolean lt, boolean ch) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            SortedSetValue zset;
            if (entry == null) {
                if (xx) return 0;
                zset = new SortedSetValue();
                putEntry(key, new Entry(DataType.ZSET, zset, null));
            } else if (entry.type != DataType.ZSET) {
                throw new WrongTypeException();
            } else {
                zset = (SortedSetValue) entry.value;
            }
            int added = 0;
            int changed = 0;
            for (SortedSetValue.Entry item : entries) {
                int bits = zset.add(item.member(), item.score(), nx, xx, gt, lt);
                if ((bits & 1) != 0) added++;
                if ((bits & 2) != 0) changed++;
            }
            if (zset.isEmpty()) removeEntry(key);
            return ch ? changed : added;
        } finally {
            wl.unlock();
        }
    }

    public int zrem(String key, List<String> members) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            if (entry == null) return 0;
            if (entry.type != DataType.ZSET) throw new WrongTypeException();
            SortedSetValue zset = (SortedSetValue) entry.value;
            int removed = 0;
            for (String m : members) {
                if (zset.remove(m)) removed++;
            }
            if (zset.isEmpty()) removeEntry(key);
            return removed;
        } finally {
            wl.unlock();
        }
    }

    public Double zscore(String key, String member) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return null;
            if (entry.type != DataType.ZSET) throw new WrongTypeException();
            return ((SortedSetValue) entry.value).score(member);
        } finally {
            rl.unlock();
        }
    }

    public Long zrank(String key, String member, boolean reverse) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return null;
            if (entry.type != DataType.ZSET) throw new WrongTypeException();
            return ((SortedSetValue) entry.value).rank(member, reverse);
        } finally {
            rl.unlock();
        }
    }

    public List<SortedSetValue.Entry> zrange(String key, int start, int stop, boolean reverse) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return List.of();
            if (entry.type != DataType.ZSET) throw new WrongTypeException();
            return ((SortedSetValue) entry.value).range(start, stop, reverse);
        } finally {
            rl.unlock();
        }
    }

    public int zcard(String key) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
        rl.lock();
        try {
            Entry entry = dataMap.get(key);
            if (entry == null || entry.isExpired(now)) return 0;
            if (entry.type != DataType.ZSET) throw new WrongTypeException();
            return ((SortedSetValue) entry.value).size();
        } finally {
            rl.unlock();
        }
    }

    public double zincrBy(String key, String member, double delta) {
        long now = clock.nowMillis();
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry entry = getActiveEntryLocked(key, now);
            SortedSetValue zset;
            if (entry == null) {
                zset = new SortedSetValue();
                putEntry(key, new Entry(DataType.ZSET, zset, null));
            } else if (entry.type != DataType.ZSET) {
                throw new WrongTypeException();
            } else {
                zset = (SortedSetValue) entry.value;
            }
            return zset.incrBy(member, delta);
        } finally {
            wl.unlock();
        }
    }

    // =========================================================================
    // LIVE STUDIO KEYSPACE INTROSPECTION
    // =========================================================================

    @SuppressWarnings("unchecked")
    public List<KeySnapshot> inspectKeys(int limit) {
        long now = clock.nowMillis();
        List<KeySnapshot> snapshots = new ArrayList<>();
        for (String key : dataMap.keySet()) {
            if (snapshots.size() >= limit) break;
            ReentrantReadWriteLock.ReadLock rl = locks.lockFor(key).readLock();
            rl.lock();
            try {
                Entry e = dataMap.get(key);
                if (e == null || e.isExpired(now)) continue;
                long ttlMs = e.pttlMillis(now);
                int size;
                String preview;
                switch (e.type) {
                    case STRING -> {
                        byte[] data = (byte[]) e.value;
                        size = data.length;
                        String s = new String(data, StandardCharsets.UTF_8);
                        preview = s.length() > 64 ? s.substring(0, 64) + "..." : s;
                    }
                    case LIST -> {
                        ArrayDeque<byte[]> l = (ArrayDeque<byte[]>) e.value;
                        size = l.size();
                        List<String> items = new ArrayList<>();
                        int i = 0;
                        for (byte[] b : l) {
                            if (i++ >= 4) break;
                            items.add(new String(b, StandardCharsets.UTF_8));
                        }
                        preview = "[" + String.join(", ", items) + (size > 4 ? ", ..." : "") + "]";
                    }
                    case HASH -> {
                        Map<String, byte[]> m = (Map<String, byte[]>) e.value;
                        size = m.size();
                        List<String> items = new ArrayList<>();
                        int i = 0;
                        for (var kv : m.entrySet()) {
                            if (i++ >= 3) break;
                            items.add(kv.getKey() + "=" + new String(kv.getValue(), StandardCharsets.UTF_8));
                        }
                        preview = "{" + String.join(", ", items) + (size > 3 ? ", ..." : "") + "}";
                    }
                    case SET -> {
                        Set<String> set = (Set<String>) e.value;
                        size = set.size();
                        List<String> items = new ArrayList<>();
                        int i = 0;
                        for (String m : set) {
                            if (i++ >= 4) break;
                            items.add(m);
                        }
                        preview = "{" + String.join(", ", items) + (size > 4 ? ", ..." : "") + "}";
                    }
                    case ZSET -> {
                        SortedSetValue zs = (SortedSetValue) e.value;
                        size = zs.size();
                        List<String> items = new ArrayList<>();
                        for (SortedSetValue.Entry ze : zs.range(0, 2, false)) {
                            items.add(ze.member() + ":" + formatRedisFloat(ze.score()));
                        }
                        preview = "[" + String.join(", ", items) + (size > 3 ? ", ..." : "") + "]";
                    }
                    default -> {
                        size = 0;
                        preview = "";
                    }
                }
                snapshots.add(new KeySnapshot(key, e.type.redisName(), ttlMs, size, preview));
            } finally {
                rl.unlock();
            }
        }
        snapshots.sort(Comparator.comparing(KeySnapshot::key));
        return snapshots;
    }

    // =========================================================================
    // INTERNAL HELPERS
    // =========================================================================

    private void putEntry(String key, Entry entry) {
        dataMap.put(key, entry);
        if (entry.expireAtEpochMs != null) {
            expiryIndex.put(key, entry.expireAtEpochMs);
        } else {
            expiryIndex.remove(key);
        }
    }

    private void removeEntry(String key) {
        dataMap.remove(key);
        expiryIndex.remove(key);
    }

    private Entry getActiveEntryLocked(String key, long now) {
        Entry current = dataMap.get(key);
        if (current == null) return null;
        if (current.isExpired(now)) {
            removeEntry(key);
            if (metrics != null) metrics.recordLazyExpiration();
            return null;
        }
        return current;
    }

    private boolean lazyDeleteIfExpired(String key, long now) {
        ReentrantReadWriteLock.WriteLock wl = locks.lockFor(key).writeLock();
        wl.lock();
        try {
            Entry current = dataMap.get(key);
            if (current != null && current.isExpired(now)) {
                removeEntry(key);
                if (metrics != null) metrics.recordLazyExpiration();
                return true;
            }
            return false;
        } finally {
            wl.unlock();
        }
    }

    public static long parseStrictLong(byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            throw new NumberFormatException("empty");
        }
        String s = new String(bytes, StandardCharsets.US_ASCII);
        char first = s.charAt(0);
        char last = s.charAt(s.length() - 1);
        if (first <= ' ' || last <= ' ' || first == '+') {
            throw new NumberFormatException("invalid Redis integer: " + s);
        }
        return Long.parseLong(s);
    }

    public static String formatRedisFloat(double value) {
        if (value == 0.0) return "0";
        BigDecimal bd = BigDecimal.valueOf(value).stripTrailingZeros();
        String plain = bd.toPlainString();
        return plain.equals("-0") ? "0" : plain;
    }
}
