package com.you.minidis.coordination;

/**
 * Common coordination interface for both TTL-based locking and Fenced-Lease locking.
 */
public interface LockManager {

    /**
     * Attempts to acquire exclusive access to the given resource.
     *
     * @param resource    Resource name / identifier
     * @param owner       Worker / client identifier
     * @param leaseMillis Duration in milliseconds for the lock/lease
     * @return LockResult containing success status, fencing token (if applicable), and expiry
     */
    LockResult acquire(String resource, String owner, long leaseMillis);

    /**
     * Atomically releases the resource if ownership (and token, if applicable) matches.
     *
     * @param resource Resource name / identifier
     * @param owner    Worker / client identifier
     * @param token    Fencing token (ignored in TTL mode, strictly enforced in Fenced mode)
     * @return true if released, false if ownership/token mismatch or not held
     */
    boolean release(String resource, String owner, long token);

    /**
     * Atomically renews the duration of an existing lock/lease.
     *
     * @param resource    Resource name / identifier
     * @param owner       Worker / client identifier
     * @param token       Fencing token (ignored in TTL mode, strictly enforced in Fenced mode)
     * @param leaseMillis Additional duration in milliseconds from now
     * @return true if renewed, false if expired or owner/token mismatch
     */
    boolean renew(String resource, String owner, long token, long leaseMillis);
}
