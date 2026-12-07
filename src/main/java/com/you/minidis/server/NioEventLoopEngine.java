package com.you.minidis.server;

import com.you.minidis.command.CommandContext;
import com.you.minidis.command.CommandRegistry;
import com.you.minidis.config.ServerConfig;
import com.you.minidis.protocol.FastOutputBuffer;
import com.you.minidis.protocol.ParseResult;
import com.you.minidis.protocol.ProtocolException;
import com.you.minidis.protocol.RespEncoder;
import com.you.minidis.protocol.RespParser;
import com.you.minidis.protocol.RespValue;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Single-threaded NIO {@link Selector} event loop engine — mirrors original Redis's
 * I/O multiplexing concurrency model on the exact same JVM, RESP2 parser, and storage engine.
 *
 * Used alongside {@code VIRTUAL_THREADS} and {@code PLATFORM_POOL} for apples-to-apples
 * architectural performance comparisons.
 */
final class NioEventLoopEngine implements Closeable {

    private static final int INITIAL_BUF_SIZE = 32 * 1024;
    private static final int MAX_BUF_SIZE = RespParser.MAX_BULK_LENGTH + 1024;
    private static final byte[] MAX_CLIENTS_ERR = "-ERR max number of clients reached\r\n".getBytes();

    private static final class NioClientState {
        final SocketChannel channel;
        final ClientSession session = new ClientSession();
        ByteBuffer readBuf = ByteBuffer.allocate(INITIAL_BUF_SIZE);
        final FastOutputBuffer encodeBuf = new FastOutputBuffer(INITIAL_BUF_SIZE);
        final Deque<ByteBuffer> writeQueue = new ArrayDeque<>();
        boolean closeAfterWrite = false;

        NioClientState(SocketChannel channel) {
            this.channel = channel;
        }
    }

    private final ServerConfig config;
    private final CommandRegistry registry;
    private final CommandContext context;
    private final AtomicBoolean running = new AtomicBoolean(false);

    private Selector selector;
    private ServerSocketChannel serverChannel;
    private Thread loopThread;
    private int boundPort;

    NioEventLoopEngine(ServerConfig config, CommandRegistry registry, CommandContext context) {
        this.config = config;
        this.registry = registry;
        this.context = context;
    }

    int start() throws IOException {
        selector = Selector.open();
        serverChannel = ServerSocketChannel.open();
        serverChannel.configureBlocking(false);
        serverChannel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
        serverChannel.bind(new InetSocketAddress(config.bindAddress(), config.port()), 1024);
        boundPort = ((InetSocketAddress) serverChannel.getLocalAddress()).getPort();
        serverChannel.register(selector, SelectionKey.OP_ACCEPT);

        running.set(true);
        loopThread = new Thread(this::eventLoop, "minidis-nio-event-loop");
        loopThread.setDaemon(true);
        loopThread.start();
        return boundPort;
    }

    private void eventLoop() {
        while (running.get()) {
            try {
                selector.select(50);
                Iterator<SelectionKey> it = selector.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();
                    if (!key.isValid()) continue;

                    if (key.isAcceptable()) {
                        handleAccept();
                    } else {
                        if (key.isReadable()) {
                            handleRead(key);
                        }
                        if (key.isValid() && key.isWritable()) {
                            handleWrite(key);
                        }
                    }
                }
            } catch (ClosedSelectorException e) {
                break;
            } catch (IOException ignored) {
                if (!running.get()) break;
            }
        }
    }

    private void handleAccept() {
        while (true) {
            SocketChannel client = null;
            try {
                client = serverChannel.accept();
                if (client == null) break;

                if (context.metrics().getActiveConnections() >= config.maxConnections()) {
                    context.metrics().recordConnectionRejected();
                    try {
                        client.write(ByteBuffer.wrap(MAX_CLIENTS_ERR));
                    } catch (IOException ignored) {}
                    client.close();
                    continue;
                }

                client.configureBlocking(false);
                client.setOption(StandardSocketOptions.TCP_NODELAY, true);
                NioClientState state = new NioClientState(client);
                client.register(selector, SelectionKey.OP_READ, state);
                context.metrics().recordConnectionOpened();
            } catch (IOException e) {
                if (client != null) {
                    try { client.close(); } catch (IOException ignored) {}
                }
                break;
            }
        }
    }

    private void handleRead(SelectionKey key) {
        NioClientState state = (NioClientState) key.attachment();
        SocketChannel channel = state.channel;
        try {
            if (!state.readBuf.hasRemaining()) {
                int newCap = Math.min(MAX_BUF_SIZE, state.readBuf.capacity() * 2);
                if (newCap <= state.readBuf.capacity()) {
                    closeClient(key, state);
                    return;
                }
                ByteBuffer larger = ByteBuffer.allocate(newCap);
                state.readBuf.flip();
                larger.put(state.readBuf);
                state.readBuf = larger;
            }

            int n = channel.read(state.readBuf);
            if (n == -1) {
                closeClient(key, state);
                return;
            }
            if (n == 0) {
                return;
            }
            context.metrics().recordBytesRead(n);

            state.readBuf.flip();
            while (state.readBuf.hasRemaining()) {
                ParseResult parsed;
                try {
                    parsed = RespParser.parse(state.readBuf);
                } catch (ProtocolException e) {
                    RespEncoder.encodeTo(new RespValue.Error("ERR " + e.getMessage()), state.encodeBuf);
                    state.closeAfterWrite = true;
                    break;
                }

                if (parsed instanceof ParseResult.Done done) {
                    RespValue val = done.value();
                    RespValue reply = ClientConnection.executeParsed(val, registry, context, state.session);
                    if (reply != null) {
                        RespEncoder.encodeTo(reply, state.encodeBuf);
                    }
                    if (ClientConnection.isQuitCommand(val)) {
                        state.closeAfterWrite = true;
                        break;
                    }
                } else {
                    break;
                }
            }
            state.readBuf.compact();

            if (!state.encodeBuf.isEmpty()) {
                state.writeQueue.addLast(state.encodeBuf.toByteBufferCopy());
                state.encodeBuf.reset();
                flushWrites(key, state);
            }
        } catch (IOException e) {
            closeClient(key, state);
        }
    }

    private void handleWrite(SelectionKey key) {
        NioClientState state = (NioClientState) key.attachment();
        try {
            flushWrites(key, state);
        } catch (IOException e) {
            closeClient(key, state);
        }
    }

    private void flushWrites(SelectionKey key, NioClientState state) throws IOException {
        while (!state.writeQueue.isEmpty()) {
            ByteBuffer head = state.writeQueue.peekFirst();
            int written = state.channel.write(head);
            if (written > 0) {
                context.metrics().recordBytesWritten(written);
            }
            if (head.hasRemaining()) {
                key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
                return;
            }
            state.writeQueue.pollFirst();
        }
        key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
        if (state.closeAfterWrite) {
            closeClient(key, state);
        }
    }

    private void closeClient(SelectionKey key, NioClientState state) {
        key.cancel();
        try {
            state.channel.close();
        } catch (IOException ignored) {}
        context.metrics().recordConnectionClosed();
    }

    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        if (selector != null) {
            selector.wakeup();
            for (SelectionKey k : selector.keys()) {
                try {
                    k.channel().close();
                } catch (IOException ignored) {}
            }
            try {
                selector.close();
            } catch (IOException ignored) {}
        }
        if (serverChannel != null) {
            try {
                serverChannel.close();
            } catch (IOException ignored) {}
        }
        if (loopThread != null) {
            loopThread.interrupt();
        }
    }
}
