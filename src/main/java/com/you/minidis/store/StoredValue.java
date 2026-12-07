package com.you.minidis.store;

import java.util.Arrays;

/**
 * Value container storing raw binary bytes and optional expiration timestamp.
 */
public record StoredValue(byte[] data, Long expireAtEpochMs) {

    public StoredValue {
        data = (data == null) ? new byte[0] : data.clone();
    }

    @Override
    public byte[] data() {
        return data.clone();
    }

    public boolean isExpired(long now) {
        return expireAtEpochMs != null && expireAtEpochMs <= now;
    }

    public long ttlSeconds(long now) {
        if (expireAtEpochMs == null) {
            return -1;
        }
        if (expireAtEpochMs <= now) {
            return -2;
        }
        long diff = expireAtEpochMs - now;
        return (diff + 999) / 1000; // ceil rounding or nearest
    }

    public long pttlMillis(long now) {
        if (expireAtEpochMs == null) {
            return -1;
        }
        if (expireAtEpochMs <= now) {
            return -2;
        }
        return expireAtEpochMs - now;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof StoredValue that)) return false;
        return Arrays.equals(data, that.data) &&
                ((expireAtEpochMs == null && that.expireAtEpochMs == null) ||
                 (expireAtEpochMs != null && expireAtEpochMs.equals(that.expireAtEpochMs)));
    }

    @Override
    public int hashCode() {
        int result = Arrays.hashCode(data);
        result = 31 * result + (expireAtEpochMs != null ? expireAtEpochMs.hashCode() : 0);
        return result;
    }
}
