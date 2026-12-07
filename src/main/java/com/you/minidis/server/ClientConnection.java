package com.you.minidis.server;

import com.you.minidis.command.CommandContext;
import com.you.minidis.command.CommandRegistry;
import com.you.minidis.protocol.FastOutputBuffer;
import com.you.minidis.protocol.ParseResult;
import com.you.minidis.protocol.ProtocolException;
import com.you.minidis.protocol.RespEncoder;
import com.you.minidis.protocol.RespParser;
import com.you.minidis.protocol.RespValue;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Pin-free Virtual-Thread client connection handler.
 *
 * <h3>Hot-Path Optimizations</h3>
 * <ul>
 *     <li><b>Direct Socket Read into ByteBuffer Backing Array:</b> Eliminates intermediate read-buffer copies.</li>
 *     <li><b>Zero-Lock {@link FastOutputBuffer}:</b> Replaces synchronized {@code BufferedOutputStream},
 *         eliminating carrier-thread pinning on blocking socket flushes.</li>
 *     <li><b>Pipelined Batch Flushing:</b> Executes every complete RESP2 frame available in the read buffer
 *         and issues a single {@code write()} syscall per read batch.</li>
 * </ul>
 */
public class ClientConnection implements Runnable {

    private static final int INITIAL_BUFFER_SIZE = 4 * 1024; // 4 KB per conn (~8 KB total -> 1,000 conns = ~8 MB!), auto-grows on large payloads
    private static final int MAX_BUFFER_SIZE = RespParser.MAX_BULK_LENGTH + 1024;

    private final Socket socket;
    private final CommandRegistry registry;
    private final CommandContext context;
    private final ClientSession session = new ClientSession();

    public ClientConnection(Socket socket, CommandRegistry registry, CommandContext context) {
        this.socket = socket;
        this.registry = registry;
        this.context = context;
    }

    @Override
    public void run() {
        ByteBuffer inBuffer = ByteBuffer.allocate(INITIAL_BUFFER_SIZE);
        FastOutputBuffer outBuffer = new FastOutputBuffer(INITIAL_BUFFER_SIZE);

        context.metrics().recordConnectionOpened();
        try (socket;
             InputStream in = socket.getInputStream();
             OutputStream rawOut = socket.getOutputStream()) {

            while (!socket.isClosed()) {
                // inBuffer is ALWAYS in WRITE mode here: unread data is [0..position), free space is [position..capacity)
                if (!inBuffer.hasRemaining()) {
                    int newCap = Math.min(MAX_BUFFER_SIZE, inBuffer.capacity() * 2);
                    if (newCap <= inBuffer.capacity()) {
                        RespEncoder.encodeTo(new RespValue.Error("ERR Protocol error: query buffer exceeded limit"), outBuffer);
                        outBuffer.flushTo(rawOut);
                        return;
                    }
                    ByteBuffer larger = ByteBuffer.allocate(newCap);
                    inBuffer.flip();
                    larger.put(inBuffer);
                    inBuffer = larger;
                }

                // Blocking read directly into backing array; cleanly unmounts Virtual Thread when idle
                int bytesRead = in.read(inBuffer.array(), inBuffer.position(), inBuffer.remaining());
                if (bytesRead == -1) {
                    break;
                }
                context.metrics().recordBytesRead(bytesRead);
                inBuffer.position(inBuffer.position() + bytesRead);
                inBuffer.flip();

                boolean shouldClose = false;

                while (inBuffer.hasRemaining()) {
                    ParseResult result;
                    try {
                        result = RespParser.parse(inBuffer);
                    } catch (ProtocolException e) {
                        RespEncoder.encodeTo(new RespValue.Error("ERR " + e.getMessage()), outBuffer);
                        int written = outBuffer.flushTo(rawOut);
                        context.metrics().recordBytesWritten(written);
                        return;
                    }

                    if (result instanceof ParseResult.Done done) {
                        RespValue parsed = done.value();
                        RespValue reply = executeParsed(parsed, registry, context, session);
                        if (reply != null) {
                            RespEncoder.encodeTo(reply, outBuffer);
                        }
                        if (isQuitCommand(parsed)) {
                            shouldClose = true;
                            break;
                        }
                    } else {
                        break;
                    }
                }

                if (!outBuffer.isEmpty()) {
                    int written = outBuffer.flushTo(rawOut);
                    context.metrics().recordBytesWritten(written);
                }

                if (shouldClose) {
                    return;
                }

                inBuffer.compact();
            }

        } catch (IOException ignored) {
            // Normal client disconnect or socket close
        } finally {
            context.metrics().recordConnectionClosed();
        }
    }

    static RespValue executeParsed(RespValue value, CommandRegistry registry, CommandContext context, ClientSession session) {
        if (!(value instanceof RespValue.Array array) || array.elements().isEmpty()) {
            return new RespValue.Error("ERR invalid command format");
        }

        List<RespValue> elements = array.elements();
        byte[] cmdNameBytes = extractBytes(elements.getFirst());
        if (cmdNameBytes == null) {
            return new RespValue.Error("ERR command name must be a string");
        }

        String cmdName = new String(cmdNameBytes, StandardCharsets.UTF_8);
        int argCount = elements.size() - 1;
        List<byte[]> args = argCount == 0 ? List.of() : new ArrayList<>(argCount);
        for (int i = 1; i < elements.size(); i++) {
            byte[] argBytes = extractBytes(elements.get(i));
            if (argBytes == null) {
                return new RespValue.Error("ERR command arguments must be binary strings");
            }
            args.add(argBytes);
        }

        return registry.dispatch(context, session, cmdName, args);
    }

    static boolean isQuitCommand(RespValue value) {
        if (value instanceof RespValue.Array array && !array.elements().isEmpty()) {
            byte[] b = extractBytes(array.elements().getFirst());
            if (b != null && b.length == 4) {
                return (b[0] == 'Q' || b[0] == 'q')
                        && (b[1] == 'U' || b[1] == 'u')
                        && (b[2] == 'I' || b[2] == 'i')
                        && (b[3] == 'T' || b[3] == 't');
            }
        }
        return false;
    }

    private static byte[] extractBytes(RespValue value) {
        if (value instanceof RespValue.BulkString b) {
            return b.rawBytes();
        }
        if (value instanceof RespValue.SimpleString s) {
            return s.value().getBytes(StandardCharsets.UTF_8);
        }
        return null;
    }
}
