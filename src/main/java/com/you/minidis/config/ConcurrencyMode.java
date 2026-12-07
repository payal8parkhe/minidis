package com.you.minidis.config;

/**
 * Pluggable concurrency architecture modes for Minidis.
 * Allows direct apples-to-apples benchmarking on the exact same JVM, RESP2 parser,
 * and storage engine.
 */
public enum ConcurrencyMode {
    /**
     * Java 21+ Project Loom Virtual Thread per TCP connection.
     * Unmounts from carrier OS threads during blocking socket I/O and scales
     * command execution across all CPU cores via pin-free striped storage.
     */
    VIRTUAL_THREADS("virtual-threads"),

    /**
     * Single-threaded non-blocking NIO {@link java.nio.channels.Selector} event loop.
     * Mirrors original Redis's single-threaded I/O multiplexing architecture on the JVM.
     */
    NIO_EVENT_LOOP("nio-event-loop"),

    /**
     * Classic bounded OS Platform Thread Pool ({@code Executors.newFixedThreadPool}).
     * Demonstrates thread starvation and tail-latency degradation under high connection counts.
     */
    PLATFORM_POOL("platform-pool");

    private final String label;

    ConcurrencyMode(String label) {
        this.label = label;
    }

    public String label() {
        return label;
    }

    public static ConcurrencyMode fromString(String value) {
        if (value == null) return VIRTUAL_THREADS;
        return switch (value.trim().toLowerCase()) {
            case "vt", "virtual", "virtual-threads", "virtual_threads" -> VIRTUAL_THREADS;
            case "nio", "event-loop", "event_loop", "nio-event-loop", "nio_event_loop", "single" -> NIO_EVENT_LOOP;
            case "platform", "pool", "platform-pool", "platform_pool" -> PLATFORM_POOL;
            default -> VIRTUAL_THREADS;
        };
    }
}
