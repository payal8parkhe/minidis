package com.you.minidis.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Encodes {@link RespValue} objects directly into either a {@link FastOutputBuffer}
 * (zero-allocation hot path) or a {@link ByteBuffer}.
 */
public final class RespEncoder {

    private static final byte[] CRLF = new byte[]{'\r', '\n'};
    private static final byte[] OK_WIRE = "+OK\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] PONG_WIRE = "+PONG\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] QUEUED_WIRE = "+QUEUED\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] NULL_BULK = "$-1\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] NULL_ARRAY = "*-1\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] ZERO_WIRE = ":0\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] ONE_WIRE = ":1\r\n".getBytes(StandardCharsets.US_ASCII);

    private RespEncoder() {}

    /**
     * Zero-allocation wire encoding directly into a per-connection {@link FastOutputBuffer}.
     */
    public static void encodeTo(RespValue value, FastOutputBuffer out) {
        switch (value) {
            case RespValue.SimpleString s -> {
                String v = s.value();
                if ("OK".equals(v)) {
                    out.writeBytes(OK_WIRE);
                } else if ("PONG".equals(v)) {
                    out.writeBytes(PONG_WIRE);
                } else if ("QUEUED".equals(v)) {
                    out.writeBytes(QUEUED_WIRE);
                } else {
                    out.writeByte((byte) '+');
                    out.writeUtf8(v);
                    out.writeBytes(CRLF);
                }
            }
            case RespValue.Error e -> {
                out.writeByte((byte) '-');
                out.writeUtf8(e.message());
                out.writeBytes(CRLF);
            }
            case RespValue.IntegerNumber i -> {
                long v = i.value();
                if (v == 0L) {
                    out.writeBytes(ZERO_WIRE);
                } else if (v == 1L) {
                    out.writeBytes(ONE_WIRE);
                } else {
                    out.writeByte((byte) ':');
                    out.writeLong(v);
                    out.writeBytes(CRLF);
                }
            }
            case RespValue.BulkString b -> {
                byte[] data = b.rawBytes();
                out.writeByte((byte) '$');
                out.writeLong(data.length);
                out.writeBytes(CRLF);
                out.writeBytes(data);
                out.writeBytes(CRLF);
            }
            case RespValue.NullBulkString ignored -> out.writeBytes(NULL_BULK);
            case RespValue.Array a -> {
                out.writeByte((byte) '*');
                out.writeLong(a.elements().size());
                out.writeBytes(CRLF);
                for (RespValue elem : a.elements()) {
                    encodeTo(elem, out);
                }
            }
            case RespValue.NullArray ignored -> out.writeBytes(NULL_ARRAY);
        }
    }

    /**
     * Encodes a RespValue directly into the provided destination ByteBuffer.
     */
    public static void encode(RespValue value, ByteBuffer out) {
        switch (value) {
            case RespValue.SimpleString s -> {
                out.put((byte) '+');
                out.put(s.value().getBytes(StandardCharsets.UTF_8));
                out.put(CRLF);
            }
            case RespValue.Error e -> {
                out.put((byte) '-');
                out.put(e.message().getBytes(StandardCharsets.UTF_8));
                out.put(CRLF);
            }
            case RespValue.IntegerNumber i -> {
                out.put((byte) ':');
                putLong(out, i.value());
                out.put(CRLF);
            }
            case RespValue.BulkString b -> {
                byte[] data = b.rawBytes();
                out.put((byte) '$');
                putLong(out, data.length);
                out.put(CRLF);
                out.put(data);
                out.put(CRLF);
            }
            case RespValue.NullBulkString ignored -> out.put(NULL_BULK);
            case RespValue.Array a -> {
                out.put((byte) '*');
                putLong(out, a.elements().size());
                out.put(CRLF);
                for (RespValue elem : a.elements()) {
                    encode(elem, out);
                }
            }
            case RespValue.NullArray ignored -> out.put(NULL_ARRAY);
        }
    }

    /**
     * Encodes a RespValue into a newly allocated byte[] for tests and utilities.
     */
    public static byte[] toBytes(RespValue value) {
        FastOutputBuffer buf = new FastOutputBuffer(estimateSize(value));
        encodeTo(value, buf);
        return buf.toByteArray();
    }

    /**
     * Encodes a command (name + args) as a standard RESP2 Bulk Array wire frame.
     */
    public static byte[] encodeCommand(java.util.List<byte[]> parts) {
        FastOutputBuffer buf = new FastOutputBuffer(64);
        buf.writeByte((byte) '*');
        buf.writeLong(parts.size());
        buf.writeBytes(CRLF);
        for (byte[] p : parts) {
            buf.writeByte((byte) '$');
            buf.writeLong(p.length);
            buf.writeBytes(CRLF);
            buf.writeBytes(p);
            buf.writeBytes(CRLF);
        }
        return buf.toByteArray();
    }

    private static void putLong(ByteBuffer out, long val) {
        out.put(Long.toString(val).getBytes(StandardCharsets.US_ASCII));
    }

    private static int estimateSize(RespValue value) {
        return switch (value) {
            case RespValue.SimpleString s -> s.value().length() + 16;
            case RespValue.Error e -> e.message().length() + 16;
            case RespValue.IntegerNumber ignored -> 24;
            case RespValue.BulkString b -> b.rawBytes().length + 24;
            case RespValue.NullBulkString ignored -> 8;
            case RespValue.Array a -> {
                int sum = 24;
                for (RespValue elem : a.elements()) {
                    sum += estimateSize(elem);
                }
                yield sum;
            }
            case RespValue.NullArray ignored -> 8;
        };
    }
}
