package com.you.minidis.command;

import com.you.minidis.config.ServerConfig;
import com.you.minidis.coordination.FencedLeaseManager;
import com.you.minidis.coordination.ProtectedResourceManager;
import com.you.minidis.coordination.TtlLockManager;
import com.you.minidis.metrics.ServerMetrics;
import com.you.minidis.store.Clock;
import com.you.minidis.store.StorageEngine;

import java.util.Objects;

/**
 * Execution context provided to all commands.
 */
public record CommandContext(
        StorageEngine storage,
        TtlLockManager ttlLockManager,
        FencedLeaseManager fencedLeaseManager,
        ProtectedResourceManager protectedResourceManager,
        Clock clock,
        ServerConfig config,
        ServerMetrics metrics
) {
    public CommandContext {
        Objects.requireNonNull(storage);
        Objects.requireNonNull(ttlLockManager);
        Objects.requireNonNull(fencedLeaseManager);
        Objects.requireNonNull(protectedResourceManager);
        Objects.requireNonNull(clock);
        Objects.requireNonNull(config);
        Objects.requireNonNull(metrics);
    }

    public CommandContext(
            StorageEngine storage,
            TtlLockManager ttlLockManager,
            FencedLeaseManager fencedLeaseManager,
            ProtectedResourceManager protectedResourceManager,
            Clock clock,
            ServerConfig config
    ) {
        this(storage, ttlLockManager, fencedLeaseManager, protectedResourceManager, clock, config, new ServerMetrics());
    }

    public static CommandContext standard(StorageEngine storage, ServerConfig config) {
        return standard(storage, config, new ServerMetrics());
    }

    public static CommandContext standard(StorageEngine storage, ServerConfig config, ServerMetrics metrics) {
        Clock clock = storage.getClock();
        return new CommandContext(
                storage,
                new TtlLockManager(clock),
                new FencedLeaseManager(clock),
                new ProtectedResourceManager(),
                clock,
                config,
                metrics
        );
    }
}
