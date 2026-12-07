package com.you.minidis.coordination;

import com.you.minidis.store.StripedLockTable;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Downstream Protected Resource (pin-free via StripedLockTable).
 * Remembers the highest accepted fencing token per resource.
 * Rejects any write attempted with an older (stale) or equal token,
 * solving the famous Martin Kleppmann / distributed systems zombie worker hazard.
 */
public class ProtectedResourceManager {

    public record WriteResult(boolean accepted, long highestAcceptedToken, String message) {
        public static WriteResult accepted(long token) {
            return new WriteResult(true, token, "ACCEPTED");
        }

        public static WriteResult rejected(long highestAccepted, long attemptedToken) {
            return new WriteResult(false, highestAccepted,
                    "REJECTED: Stale token " + attemptedToken + " <= highest accepted " + highestAccepted);
        }
    }

    private record ResourceState(long highestToken, byte[] data) {}

    private final ConcurrentHashMap<String, ResourceState> resourceStates = new ConcurrentHashMap<>();
    private final StripedLockTable stripeLocks = new StripedLockTable(128);

    /**
     * Atomically validates token monotonicity and writes data if valid.
     */
    public WriteResult write(String resource, long token, byte[] data) {
        ReentrantReadWriteLock.WriteLock wl = stripeLocks.lockFor(resource).writeLock();
        wl.lock();
        try {
            ResourceState current = resourceStates.get(resource);
            if (current == null || token > current.highestToken()) {
                resourceStates.put(resource, new ResourceState(token, data.clone()));
                return WriteResult.accepted(token);
            }
            return WriteResult.rejected(current.highestToken(), token);
        } finally {
            wl.unlock();
        }
    }

    /**
     * Unconditional write (simulating what happens without fencing tokens under TTL locking).
     */
    public void unconditionalWrite(String resource, byte[] data) {
        ReentrantReadWriteLock.WriteLock wl = stripeLocks.lockFor(resource).writeLock();
        wl.lock();
        try {
            resourceStates.put(resource, new ResourceState(0L, data.clone()));
        } finally {
            wl.unlock();
        }
    }

    public byte[] read(String resource) {
        ResourceState state = resourceStates.get(resource);
        return state != null ? state.data().clone() : null;
    }

    public long getHighestAcceptedToken(String resource) {
        ResourceState state = resourceStates.get(resource);
        return state != null ? state.highestToken() : 0L;
    }

    public void clear() {
        resourceStates.clear();
    }
}
