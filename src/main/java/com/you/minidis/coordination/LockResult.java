package com.you.minidis.coordination;

/**
 * Result of a lock or lease acquisition attempt.
 */
public record LockResult(
        boolean acquired,
        long fencingToken,
        String owner,
        long expiresAtEpochMs,
        String message
) {
    public static LockResult success(String owner, long token, long expiresAtEpochMs) {
        return new LockResult(true, token, owner, expiresAtEpochMs, "OK");
    }

    public static LockResult failed(String currentOwner, long expiresAtEpochMs, String message) {
        return new LockResult(false, 0, currentOwner, expiresAtEpochMs, message);
    }
}
