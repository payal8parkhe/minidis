package com.you.minidis.store;

/**
 * Redis value types supported by Minidis.
 */
public enum DataType {
    STRING("string"),
    LIST("list"),
    HASH("hash"),
    SET("set"),
    ZSET("zset");

    private final String redisName;

    DataType(String redisName) {
        this.redisName = redisName;
    }

    public String redisName() {
        return redisName;
    }
}
