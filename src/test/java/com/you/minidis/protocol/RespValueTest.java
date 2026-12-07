package com.you.minidis.protocol;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class RespValueTest {

    @Test
    void testSimpleString() {
        var val = new RespValue.SimpleString("OK");
        assertArrayEquals("+OK\r\n".getBytes(StandardCharsets.UTF_8), val.serialize());
    }

    @Test
    void testError() {
        var val = new RespValue.Error("ERR unknown command");
        assertArrayEquals("-ERR unknown command\r\n".getBytes(StandardCharsets.UTF_8), val.serialize());
    }

    @Test
    void testInteger() {
        var val = new RespValue.IntegerNumber(1000);
        assertArrayEquals(":1000\r\n".getBytes(StandardCharsets.US_ASCII), val.serialize());
    }

    @Test
    void testBulkString() {
        var val = new RespValue.BulkString("hello".getBytes(StandardCharsets.UTF_8));
        assertArrayEquals("$5\r\nhello\r\n".getBytes(StandardCharsets.US_ASCII), val.serialize());
    }

    @Test
    void testNullBulkString() {
        var val = new RespValue.NullBulkString();
        assertArrayEquals("$-1\r\n".getBytes(StandardCharsets.US_ASCII), val.serialize());
    }

    @Test
    void testArray() {
        var val = new RespValue.Array(List.of(
                new RespValue.BulkString("foo".getBytes(StandardCharsets.UTF_8)),
                new RespValue.BulkString("bar".getBytes(StandardCharsets.UTF_8))
        ));
        assertArrayEquals("*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n".getBytes(StandardCharsets.US_ASCII), val.serialize());
    }

    @Test
    void testNullArray() {
        var val = new RespValue.NullArray();
        assertArrayEquals("*-1\r\n".getBytes(StandardCharsets.US_ASCII), val.serialize());
    }

    @Test
    void testBulkStringEquality() {
        byte[] bytes1 = new byte[]{1, 2, 3};
        byte[] bytes2 = new byte[]{1, 2, 3};
        var b1 = new RespValue.BulkString(bytes1);
        var b2 = new RespValue.BulkString(bytes2);

        // In Redis, two bulk strings with identical bytes must be equal.
        assertEquals(b1, b2, "BulkString should compare content, not byte[] reference identity");
    }
}

