package com.you.minidis.server;

import com.you.minidis.command.CommandContext;
import com.you.minidis.command.CommandRegistry;
import com.you.minidis.config.ConcurrencyMode;
import com.you.minidis.config.ServerConfig;
import com.you.minidis.metrics.ServerMetrics;
import com.you.minidis.store.Clock;
import com.you.minidis.store.StorageEngine;

import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Multi-engine Redis-compatible TCP Server supporting:
 * <ol>
 *     <li>{@link ConcurrencyMode#VIRTUAL_THREADS} — Java 21+ Project Loom virtual thread per connection</li>
 *     <li>{@link ConcurrencyMode#NIO_EVENT_LOOP} — Single-threaded non-blocking Selector event loop (Redis model)</li>
 *     <li>{@link ConcurrencyMode#PLATFORM_POOL} — Fixed OS platform thread pool</li>
 * </ol>
 * Manages client lifecycles, connection limits, active expiration cron, and 1-second telemetry ticks.
 */
public class TcpServer implements Closeable {

    private static final byte[] MAX_CLIENTS_ERR =
            "-ERR max number of clients reached\r\n".getBytes(StandardCharsets.US_ASCII);

    private final ServerConfig config;
    private final StorageEngine storage;
    private final CommandRegistry registry;
    private final CommandContext context;

    private ServerSocket serverSocket;
    private ExecutorService clientExecutor;
    private ScheduledExecutorService cronExecutor;
    private Thread acceptorThread;
    private NioEventLoopEngine nioEngine;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private int boundPort;

    public TcpServer(ServerConfig config, StorageEngine storage, CommandRegistry registry, CommandContext context) {
        this.config = Objects.requireNonNull(config);
        this.storage = Objects.requireNonNull(storage);
        this.registry = Objects.requireNonNull(registry);
        this.context = Objects.requireNonNull(context);
    }

    public static TcpServer create(ServerConfig config) {
        ServerMetrics metrics = new ServerMetrics();
        StorageEngine storage = new StorageEngine(Clock.SYSTEM, metrics);
        CommandRegistry registry = CommandRegistry.createDefault();
        CommandContext context = CommandContext.standard(storage, config, metrics);
        return new TcpServer(config, storage, registry, context);
    }

    public synchronized void start() throws IOException {
        if (running.get()) {
            return;
        }

        ConcurrencyMode mode = config.concurrencyMode();
        if (mode == ConcurrencyMode.NIO_EVENT_LOOP) {
            nioEngine = new NioEventLoopEngine(config, registry, context);
            this.boundPort = nioEngine.start();
        } else {
            serverSocket = new ServerSocket();
            serverSocket.setReuseAddress(true);
            serverSocket.bind(new InetSocketAddress(config.bindAddress(), config.port()), 1024);
            this.boundPort = serverSocket.getLocalPort();

            if (mode == ConcurrencyMode.VIRTUAL_THREADS) {
                ThreadFactory vtFactory = Thread.ofVirtual().name("minidis-vt-", 0).factory();
                this.clientExecutor = Executors.newThreadPerTaskExecutor(vtFactory);
            } else {
                int poolSize = Math.max(1, config.platformPoolSize());
                this.clientExecutor = Executors.newFixedThreadPool(poolSize, r -> {
                    Thread t = new Thread(r, "minidis-platform-worker");
                    t.setDaemon(true);
                    return t;
                });
            }
        }

        // Background scheduler: active expiration (100ms) + ops/sec metrics snapshot (1000ms)
        this.cronExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "minidis-cron");
            t.setDaemon(true);
            return t;
        });

        cronExecutor.scheduleAtFixedRate(() -> {
            try {
                storage.activeExpireCycle(20);
            } catch (Throwable ignored) {}
        }, 100, 100, TimeUnit.MILLISECONDS);

        cronExecutor.scheduleAtFixedRate(() -> {
            try {
                context.metrics().tickSecond();
            } catch (Throwable ignored) {}
        }, 1, 1, TimeUnit.SECONDS);

        running.set(true);

        if (mode != ConcurrencyMode.NIO_EVENT_LOOP) {
            acceptorThread = new Thread(this::acceptLoop, "minidis-acceptor");
            acceptorThread.setDaemon(true);
            acceptorThread.start();
        }
    }

    private void acceptLoop() {
        while (running.get() && !serverSocket.isClosed()) {
            try {
                Socket clientSocket = serverSocket.accept();
                if (context.metrics().getActiveConnections() >= config.maxConnections()) {
                    context.metrics().recordConnectionRejected();
                    try (Socket s = clientSocket; OutputStream os = s.getOutputStream()) {
                        os.write(MAX_CLIENTS_ERR);
                        os.flush();
                    } catch (IOException ignored) {}
                    continue;
                }

                clientSocket.setTcpNoDelay(true);
                clientExecutor.submit(new ClientConnection(clientSocket, registry, context));
            } catch (IOException e) {
                if (!running.get()) {
                    break;
                }
            }
        }
    }

    public int getBoundPort() {
        return boundPort;
    }

    public boolean isRunning() {
        return running.get();
    }

    public ServerConfig getConfig() {
        return config;
    }

    public StorageEngine getStorage() {
        return storage;
    }

    public CommandRegistry getRegistry() {
        return registry;
    }

    public CommandContext getContext() {
        return context;
    }

    public ServerMetrics getMetrics() {
        return context.metrics();
    }

    @Override
    public synchronized void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }

        if (nioEngine != null) {
            nioEngine.close();
        }

        try {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close();
            }
        } catch (IOException ignored) {}

        if (cronExecutor != null) {
            cronExecutor.shutdownNow();
        }

        if (clientExecutor != null) {
            clientExecutor.shutdownNow();
            try {
                clientExecutor.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        if (acceptorThread != null) {
            acceptorThread.interrupt();
        }
    }
}
