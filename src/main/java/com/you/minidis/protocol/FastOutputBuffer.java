package com.you.minidis.protocol;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Unsynchronized, zero-pinning per-connection output buffer.
 *
 * Replaces {@link java.io.BufferedOutputStream} on the virtual-thread hot path:
 * because each {@code ClientConnection} is owned exclusively by a single Virtual Thread,
 * eliminating monitor locking avoids carrier-thread pinning and eliminates lock overhead
 * during pipelined response encoding and socket flushing.
 */
public final class FastOutputBuffer {

    private byte[] buf;
    private int count;

    public FastOutputBuffer(int initialCapacity) {
        this.buf = new byte[Math.max(256, initialCapacity)];
        this.count = 0;
    }

    public void writeByte(byte b) {
        ensureCapacity(1);
        buf[count++] = b;
    }

    public void writeBytes(byte[] src) {
        writeBytes(src, 0, src.length);
    }

    public void writeBytes(byte[] src, int offset, int len) {
        if (len == 0) return;
        ensureCapacity(len);
        System.arraycopy(src, offset, buf, count, len);
        count += len;
    }

    public void writeAscii(String s) {
        int len = s.length();
        ensureCapacity(len);
        for (int i = 0; i < len; i++) {
            buf[count++] = (byte) s.charAt(i);
        }
    }

    public void writeUtf8(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        writeBytes(bytes, 0, bytes.length);
    }

    /**
     * Zero-allocation ASCII long writer directly into the backing byte array.
     */
    public void writeLong(long val) {
        if (val == 0L) {
            writeByte((byte) '0');
            return;
        }
        if (val == Long.MIN_VALUE) {
            writeAscii("-9223372036854775808");
            return;
        }
        ensureCapacity(20);
        if (val < 0) {
            buf[count++] = '-';
            val = -val;
        }
        int start = count;
        while (val > 0) {
            long q = val / 10L;
            int rem = (int) (val - q * 10L);
            buf[count++] = (byte) ('0' + rem);
            val = q;
        }
        // reverse digits in place
        int end = count - 1;
        while (start < end) {
            byte tmp = buf[start];
            buf[start++] = buf[end];
            buf[end--] = tmp;
        }
    }

    public int size() {
        return count;
    }

    public boolean isEmpty() {
        return count == 0;
    }

    public byte[] toByteArray() {
        return Arrays.copyOf(buf, count);
    }

    public ByteBuffer toByteBufferCopy() {
        return ByteBuffer.wrap(Arrays.copyOf(buf, count));
    }

    public int flushTo(OutputStream out) throws IOException {
        if (count == 0) return 0;
        int written = count;
        out.write(buf, 0, count);
        count = 0;
        // Shrink if buffer grew unusually huge (> 1 MB) for a single bulk reply
        if (buf.length > 1024 * 1024) {
            buf = new byte[64 * 1024];
        }
        return written;
    }

    public void reset() {
        count = 0;
    }

    private void ensureCapacity(int needed) {
        int required = count + needed;
        if (required <= buf.length) return;
        int newCap = Math.max(buf.length << 1, required);
        buf = Arrays.copyOf(buf, newCap);
    }
}
