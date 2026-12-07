package com.you.minidis.protocol;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

class RespEncoderTest {

    @Test
    void testEncodeSimpleString() {
        var val = new RespValue.SimpleString("OK");
        assertArrayEquals("+OK\r\n".getBytes(StandardCharsets.UTF_8), RespEncoder.toBytes(val));
    }

    @Test
    void testEncodeError() {
        var val = new RespValue.Error("ERR unknown command 'foo'");
        assertArrayEquals("-ERR unknown command 'foo'\r\n".getBytes(StandardCharsets.UTF_8), RespEncoder.toBytes(val));
    }

    @Test
    void testEncodeInteger() {
        var val = new RespValue.IntegerNumber(42);
        assertArrayEquals(":42\r\n".getBytes(StandardCharsets.US_ASCII), RespEncoder.toBytes(val));

        var neg = new RespValue.IntegerNumber(-100);
        assertArrayEquals(":-100\r\n".getBytes(StandardCharsets.US_ASCII), RespEncoder.toBytes(neg));
    }

    @Test
    void testEncodeBulkString() {
        var val = new RespValue.BulkString("hello".getBytes(StandardCharsets.UTF_8));
        assertArrayEquals("$5\r\nhello\r\n".getBytes(StandardCharsets.US_ASCII), RespEncoder.toBytes(val));

        var empty = new RespValue.BulkString(new byte[0]);
        assertArrayEquals("$0\r\n\r\n".getBytes(StandardCharsets.US_ASCII), RespEncoder.toBytes(empty));
    }

    @Test
    void testEncodeNullBulkString() {
        var val = new RespValue.NullBulkString();
        assertArrayEquals("$-1\r\n".getBytes(StandardCharsets.US_ASCII), RespEncoder.toBytes(val));
    }

    @Test
    void testEncodeArray() {
        var val = new RespValue.Array(List.of(
                new RespValue.BulkString("foo".getBytes(StandardCharsets.UTF_8)),
                new RespValue.BulkString("bar".getBytes(StandardCharsets.UTF_8))
        ));
        assertArrayEquals("*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n".getBytes(StandardCharsets.US_ASCII), RespEncoder.toBytes(val));
    }

    @Test
    void testEncodeNullArray() {
        var val = new RespValue.NullArray();
        assertArrayEquals("*-1\r\n".getBytes(StandardCharsets.US_ASCII), RespEncoder.toBytes(val));
    }

    @Test
    void testEncodeDirectIntoByteBuffer() {
        ByteBuffer buf = ByteBuffer.allocate(64);
        RespEncoder.encode(new RespValue.SimpleString("PONG"), buf);
        buf.flip();

        byte[] dst = new byte[buf.remaining()];
        buf.get(dst);
        assertArrayEquals("+PONG\r\n".getBytes(StandardCharsets.UTF_8), dst);
    }
}

