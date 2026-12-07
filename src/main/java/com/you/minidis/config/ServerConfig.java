package com.you.minidis.config;

/**
 * Server configuration parameters.
 */
public record ServerConfig(
        int port,
        String bindAddress,
        boolean useVirtualThreads,
        int maxConnections,
        int maxMemoryBytes,
        ConcurrencyMode concurrencyMode,
        int platformPoolSize,
        int httpPort
) {
    public static final int DEFAULT_PORT = 6380;
    public static final int DEFAULT_HTTP_PORT = 8080;
    public static final String DEFAULT_BIND = "0.0.0.0";
    public static final boolean DEFAULT_USE_VIRTUAL_THREADS = true;
    public static final int DEFAULT_MAX_CONNECTIONS = 10_000;
    public static final int DEFAULT_MAX_MEMORY = 256 * 1024 * 1024; // 256 MB
    public static final int DEFAULT_PLATFORM_POOL_SIZE = Math.max(8, Runtime.getRuntime().availableProcessors() * 2);

    /**
     * Backward-compatible 5-argument constructor.
     */
    public ServerConfig(int port, String bindAddress, boolean useVirtualThreads, int maxConnections, int maxMemoryBytes) {
        this(
                port,
                bindAddress,
                useVirtualThreads,
                maxConnections,
                maxMemoryBytes,
                useVirtualThreads ? ConcurrencyMode.VIRTUAL_THREADS : ConcurrencyMode.PLATFORM_POOL,
                DEFAULT_PLATFORM_POOL_SIZE,
                -1
        );
    }

    public static ServerConfig defaultConfig() {
        return new ServerConfig(
                DEFAULT_PORT,
                DEFAULT_BIND,
                DEFAULT_USE_VIRTUAL_THREADS,
                DEFAULT_MAX_CONNECTIONS,
                DEFAULT_MAX_MEMORY,
                ConcurrencyMode.VIRTUAL_THREADS,
                DEFAULT_PLATFORM_POOL_SIZE,
                -1
        );
    }

    public static ServerConfig forPort(int port) {
        return new ServerConfig(
                port,
                DEFAULT_BIND,
                DEFAULT_USE_VIRTUAL_THREADS,
                DEFAULT_MAX_CONNECTIONS,
                DEFAULT_MAX_MEMORY,
                ConcurrencyMode.VIRTUAL_THREADS,
                DEFAULT_PLATFORM_POOL_SIZE,
                -1
        );
    }

    public static ServerConfig forMode(int port, ConcurrencyMode mode) {
        return forMode(port, mode, DEFAULT_PLATFORM_POOL_SIZE);
    }

    public static ServerConfig forMode(int port, ConcurrencyMode mode, int platformPoolSize) {
        return new ServerConfig(
                port,
                DEFAULT_BIND,
                mode == ConcurrencyMode.VIRTUAL_THREADS,
                DEFAULT_MAX_CONNECTIONS,
                DEFAULT_MAX_MEMORY,
                mode,
                platformPoolSize,
                -1
        );
    }

    public ServerConfig withHttpPort(int newHttpPort) {
        return new ServerConfig(port, bindAddress, useVirtualThreads, maxConnections, maxMemoryBytes, concurrencyMode, platformPoolSize, newHttpPort);
    }

    public ServerConfig withMaxConnections(int newMaxConnections) {
        return new ServerConfig(port, bindAddress, useVirtualThreads, newMaxConnections, maxMemoryBytes, concurrencyMode, platformPoolSize, httpPort);
    }
}
