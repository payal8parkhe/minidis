package com.you.minidis.store;

import java.util.*;

/**
 * Redis-compatible Sorted Set (ZSET) backed by dual indices:
 * <ul>
 *     <li>{@link HashMap} for O(1) member -> score lookups</li>
 *     <li>{@link TreeSet} ordered by (score ASC, member lexicographical ASC) for O(log N) range/rank ops</li>
 * </ul>
 * Mirrors Redis's dict + skiplist dual-structure semantics and tie-breaking rules.
 */
public final class SortedSetValue {

    public record Entry(String member, double score) implements Comparable<Entry> {
        @Override
        public int compareTo(Entry other) {
            int cmp = Double.compare(this.score, other.score);
            if (cmp != 0) {
                return cmp;
            }
            return this.member.compareTo(other.member);
        }
    }

    private final Map<String, Double> scores = new HashMap<>();
    private final NavigableSet<Entry> ordered = new TreeSet<>();

    /**
     * Adds or updates a member with Redis ZADD flag support.
     *
     * @return result bits: bit 0 = added new, bit 1 = changed (added or updated score)
     */
    public int add(String member, double score, boolean nx, boolean xx, boolean gt, boolean lt) {
        if (Double.isNaN(score)) {
            throw new IllegalArgumentException("resulting score is not a number (NaN)");
        }
        Double existing = scores.get(member);
        if (existing == null) {
            if (xx) {
                return 0;
            }
            scores.put(member, score);
            ordered.add(new Entry(member, score));
            return 0b11; // added + changed
        }

        if (nx) {
            return 0;
        }
        if (gt && !(score > existing)) {
            return 0;
        }
        if (lt && !(score < existing)) {
            return 0;
        }
        if (Double.compare(existing, score) == 0) {
            return 0;
        }
        ordered.remove(new Entry(member, existing));
        scores.put(member, score);
        ordered.add(new Entry(member, score));
        return 0b10; // changed only
    }

    public boolean remove(String member) {
        Double existing = scores.remove(member);
        if (existing == null) {
            return false;
        }
        ordered.remove(new Entry(member, existing));
        return true;
    }

    public Double score(String member) {
        return scores.get(member);
    }

    public double incrBy(String member, double delta) {
        Double existing = scores.get(member);
        double next = (existing == null ? 0.0 : existing) + delta;
        if (Double.isNaN(next)) {
            throw new IllegalArgumentException("resulting score is not a number (NaN)");
        }
        if (existing != null) {
            ordered.remove(new Entry(member, existing));
        }
        scores.put(member, next);
        ordered.add(new Entry(member, next));
        return next;
    }

    public Long rank(String member, boolean reverse) {
        Double score = scores.get(member);
        if (score == null) {
            return null;
        }
        Entry target = new Entry(member, score);
        long idx = 0;
        Iterable<Entry> it = reverse ? ordered.descendingSet() : ordered;
        for (Entry e : it) {
            if (e.equals(target)) {
                return idx;
            }
            idx++;
        }
        return null;
    }

    public List<Entry> range(int start, int stop, boolean reverse) {
        int size = ordered.size();
        if (size == 0) {
            return List.of();
        }
        if (start < 0) start = size + start;
        if (stop < 0) stop = size + stop;
        if (start < 0) start = 0;
        if (stop >= size) stop = size - 1;
        if (start > stop || start >= size) {
            return List.of();
        }

        List<Entry> result = new ArrayList<>(stop - start + 1);
        Iterable<Entry> it = reverse ? ordered.descendingSet() : ordered;
        int idx = 0;
        for (Entry e : it) {
            if (idx > stop) break;
            if (idx >= start) {
                result.add(e);
            }
            idx++;
        }
        return result;
    }

    public int size() {
        return scores.size();
    }

    public boolean isEmpty() {
        return scores.isEmpty();
    }

    public List<Entry> snapshot() {
        return new ArrayList<>(ordered);
    }
}
