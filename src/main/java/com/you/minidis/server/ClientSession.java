package com.you.minidis.server;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-connection state for Redis transactions (MULTI/EXEC/DISCARD) and CLIENT metadata.
 * Strictly owned by a single client connection (no synchronization required).
 */
public final class ClientSession {

    private static final AtomicLong ID_SEQ = new AtomicLong(1);

    public record QueuedCommand(String name, List<byte[]> args) {}

    private final long id;
    private String name = "";
    private int selectedDb = 0;
    private boolean inMulti = false;
    private boolean multiDirty = false;
    private final List<QueuedCommand> multiQueue = new ArrayList<>();

    public ClientSession() {
        this.id = ID_SEQ.getAndIncrement();
    }

    public long getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name == null ? "" : name;
    }

    public int getSelectedDb() {
        return selectedDb;
    }

    public void setSelectedDb(int selectedDb) {
        this.selectedDb = selectedDb;
    }

    public boolean isInMulti() {
        return inMulti;
    }

    public boolean isMultiDirty() {
        return multiDirty;
    }

    public void beginMulti() {
        this.inMulti = true;
        this.multiDirty = false;
        this.multiQueue.clear();
    }

    public void markMultiDirty() {
        this.multiDirty = true;
    }

    public void enqueue(String cmdName, List<byte[]> args) {
        this.multiQueue.add(new QueuedCommand(cmdName, args));
    }

    public List<QueuedCommand> drainMultiQueue() {
        List<QueuedCommand> copy = new ArrayList<>(multiQueue);
        clearMulti();
        return copy;
    }

    public void clearMulti() {
        this.inMulti = false;
        this.multiDirty = false;
        this.multiQueue.clear();
    }
}
