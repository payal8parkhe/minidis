package com.you.minidis.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * High-performance incremental parser for Redis Serialization Protocol (RESP2) and inline commands.
 *
 * Parses RESP integer/length headers directly from the {@link ByteBuffer} with zero temporary
 * String/byte[] allocations, and supports Redis-style quoted inline commands.
 */
public final class RespParser {

    public static final int MAX_BULK_LENGTH = 64 * 1024 * 1024;    // 64 MB
    public static final int MAX_ARRAY_LENGTH = 1_048_576;           // 1,048,576 elements
    public static final int MAX_INLINE_LENGTH = 64 * 1024;          // 64 KB

    private static final class NeedMoreDataException extends Exception {
        private static final NeedMoreDataException INSTANCE = new NeedMoreDataException();
        private NeedMoreDataException() {
            super(null, null, false, false);
        }
    }

    private RespParser() {}

    /**
     * Attempts to parse a complete RespValue from the provided ByteBuffer.
     * If the buffer does not contain enough data for a complete value, the buffer position
     * is left unchanged and ParseResult.NEED_MORE is returned.
     */
    public static ParseResult parse(ByteBuffer in) {
        int start = in.position();
        try {
            while (in.hasRemaining()) {
                byte b = in.get(in.position());
                if (b == '\r' || b == '\n') {
                    in.get();
                    start = in.position();
                } else {
                    break;
                }
            }

            if (!in.hasRemaining()) {
                return ParseResult.NEED_MORE;
            }

            RespValue value = readValue(in);
            return ParseResult.done(value);
        } catch (NeedMoreDataException e) {
            in.position(start);
            return ParseResult.NEED_MORE;
        }
    }

    /**
     * Tokenizes a Redis CLI / inline command line respecting single quotes, double quotes,
     * and escape sequences (used by both inline TCP commands and the Live Studio web CLI).
     */
    public static List<byte[]> tokenizeInline(String line) {
        List<byte[]> tokens = new ArrayList<>();
        int len = line.length();
        int i = 0;

        while (i < len) {
            while (i < len && Character.isWhitespace(line.charAt(i))) {
                i++;
            }
            if (i >= len) break;

            StringBuilder sb = new StringBuilder();
            char c = line.charAt(i);
            if (c == '"' || c == '\'') {
                char quote = c;
                i++;
                boolean closed = false;
                while (i < len) {
                    char ch = line.charAt(i++);
                    if (ch == '\\' && quote == '"' && i < len) {
                        char next = line.charAt(i++);
                        switch (next) {
                            case 'n' -> sb.append('\n');
                            case 'r' -> sb.append('\r');
                            case 't' -> sb.append('\t');
                            case '"' -> sb.append('"');
                            case '\\' -> sb.append('\\');
                            default -> sb.append(next);
                        }
                    } else if (ch == quote) {
                        closed = true;
                        break;
                    } else {
                        sb.append(ch);
                    }
                }
                if (!closed) {
                    throw new ProtocolException("Protocol error: unbalanced quotes in request");
                }
                tokens.add(sb.toString().getBytes(StandardCharsets.UTF_8));
            } else {
                while (i < len && !Character.isWhitespace(line.charAt(i))) {
                    sb.append(line.charAt(i++));
                }
                tokens.add(sb.toString().getBytes(StandardCharsets.UTF_8));
            }
        }

        return tokens;
    }

    private static RespValue readValue(ByteBuffer in) throws NeedMoreDataException {
        if (!in.hasRemaining()) {
            throw NeedMoreDataException.INSTANCE;
        }

        byte prefix = in.get(in.position());
        return switch (prefix) {
            case '+' -> {
                in.get();
                byte[] line = readLine(in, MAX_INLINE_LENGTH);
                yield new RespValue.SimpleString(new String(line, StandardCharsets.UTF_8));
            }
            case '-' -> {
                in.get();
                byte[] line = readLine(in, MAX_INLINE_LENGTH);
                yield new RespValue.Error(new String(line, StandardCharsets.UTF_8));
            }
            case ':' -> {
                in.get();
                yield new RespValue.IntegerNumber(readLongLine(in));
            }
            case '$' -> {
                in.get();
                long len = readLongLine(in);
                if (len == -1) {
                    yield new RespValue.NullBulkString();
                }
                if (len < -1) {
                    throw new ProtocolException("Protocol error: negative bulk length: " + len);
                }
                if (len > MAX_BULK_LENGTH) {
                    throw new ProtocolException("Protocol error: bulk string length " + len + " exceeds max limit of " + MAX_BULK_LENGTH);
                }

                int intLen = (int) len;
                if (in.remaining() < intLen + 2) {
                    throw NeedMoreDataException.INSTANCE;
                }

                byte[] data = new byte[intLen];
                in.get(data);
                byte cr = in.get();
                byte lf = in.get();
                if (cr != '\r' || lf != '\n') {
                    throw new ProtocolException("Protocol error: expected CRLF after bulk string data");
                }
                yield new RespValue.BulkString(data);
            }
            case '*' -> {
                in.get();
                long count = readLongLine(in);
                if (count == -1) {
                    yield new RespValue.NullArray();
                }
                if (count < -1) {
                    throw new ProtocolException("Protocol error: negative array length: " + count);
                }
                if (count > MAX_ARRAY_LENGTH) {
                    throw new ProtocolException("Protocol error: array length " + count + " exceeds max limit of " + MAX_ARRAY_LENGTH);
                }

                int intCount = (int) count;
                List<RespValue> elements = new ArrayList<>(intCount);
                for (int i = 0; i < intCount; i++) {
                    elements.add(readValue(in));
                }
                yield new RespValue.Array(elements);
            }
            default -> readInlineCommand(in);
        };
    }

    private static RespValue.Array readInlineCommand(ByteBuffer in) throws NeedMoreDataException {
        byte[] lineBytes = readLine(in, MAX_INLINE_LENGTH);
        String line = new String(lineBytes, StandardCharsets.UTF_8).trim();
        if (line.isEmpty()) {
            return new RespValue.Array(List.of());
        }
        List<byte[]> tokens = tokenizeInline(line);
        List<RespValue> elements = new ArrayList<>(tokens.size());
        for (byte[] token : tokens) {
            elements.add(new RespValue.BulkString(token));
        }
        return new RespValue.Array(elements);
    }

    /**
     * Zero-allocation ASCII signed 64-bit integer parser reading directly from the ByteBuffer up to CRLF.
     */
    private static long readLongLine(ByteBuffer in) throws NeedMoreDataException {
        int start = in.position();
        int limit = in.limit();
        int pos = start;

        if (pos >= limit) {
            throw NeedMoreDataException.INSTANCE;
        }

        boolean negative = false;
        byte first = in.get(pos);
        if (first == '-') {
            negative = true;
            pos++;
        }

        int digits = 0;
        long acc = 0; // accumulated as negative to handle Long.MIN_VALUE cleanly
        long limitVal = negative ? Long.MIN_VALUE : -Long.MAX_VALUE;
        long multMin = limitVal / 10L;

        while (pos < limit) {
            byte b = in.get(pos);
            if (b == '\r') {
                if (pos + 1 >= limit) {
                    throw NeedMoreDataException.INSTANCE;
                }
                if (in.get(pos + 1) != '\n') {
                    throw new ProtocolException("Protocol error: expected LF after CR");
                }
                if (digits == 0) {
                    throw new ProtocolException("Protocol error: empty integer");
                }
                in.position(pos + 2);
                return negative ? acc : -acc;
            }
            if (b < '0' || b > '9') {
                throw new ProtocolException("Protocol error: invalid integer byte: " + (char) b);
            }
            int d = b - '0';
            if (acc < multMin) {
                throw new ProtocolException("Protocol error: integer overflow");
            }
            acc *= 10L;
            if (acc < limitVal + d) {
                throw new ProtocolException("Protocol error: integer overflow");
            }
            acc -= d;
            digits++;
            pos++;
            if (pos - start > 64) {
                throw new ProtocolException("Protocol error: integer line too long");
            }
        }
        throw NeedMoreDataException.INSTANCE;
    }

    private static byte[] readLine(ByteBuffer in, int maxLen) throws NeedMoreDataException {
        int start = in.position();
        int limit = in.limit();
        for (int i = start; i < limit; i++) {
            if (in.get(i) == '\r') {
                if (i + 1 >= limit) {
                    throw NeedMoreDataException.INSTANCE;
                }
                if (in.get(i + 1) == '\n') {
                    int len = i - start;
                    if (len > maxLen) {
                        throw new ProtocolException("Protocol error: line length " + len + " exceeds limit " + maxLen);
                    }
                    byte[] line = new byte[len];
                    in.get(line);
                    in.get(); // '\r'
                    in.get(); // '\n'
                    return line;
                }
            }
            if (i - start > maxLen) {
                throw new ProtocolException("Protocol error: line length exceeds limit " + maxLen);
            }
        }
        throw NeedMoreDataException.INSTANCE;
    }
}
