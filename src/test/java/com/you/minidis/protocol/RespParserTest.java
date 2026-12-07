package com.you.minidis.protocol;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RespParserTest {

    @Test
    void testParseSimpleString() {
        ByteBuffer buf = ByteBuffer.wrap("+OK\r\n".getBytes(StandardCharsets.UTF_8));
        ParseResult res = RespParser.parse(buf);
        assertInstanceOf(ParseResult.Done.class, res);
        assertEquals(new RespValue.SimpleString("OK"), ((ParseResult.Done) res).value());
        assertFalse(buf.hasRemaining());
    }

    @Test
    void testParseError() {
        ByteBuffer buf = ByteBuffer.wrap("-ERR unknown command\r\n".getBytes(StandardCharsets.UTF_8));
        ParseResult res = RespParser.parse(buf);
        assertInstanceOf(ParseResult.Done.class, res);
        assertEquals(new RespValue.Error("ERR unknown command"), ((ParseResult.Done) res).value());
    }

    @Test
    void testParseInteger() {
        ByteBuffer buf = ByteBuffer.wrap(":100\r\n".getBytes(StandardCharsets.US_ASCII));
        ParseResult res = RespParser.parse(buf);
        assertInstanceOf(ParseResult.Done.class, res);
        assertEquals(new RespValue.IntegerNumber(100), ((ParseResult.Done) res).value());
    }

    @Test
    void testParseBulkString() {
        ByteBuffer buf = ByteBuffer.wrap("$5\r\nhello\r\n".getBytes(StandardCharsets.UTF_8));
        ParseResult res = RespParser.parse(buf);
        assertInstanceOf(ParseResult.Done.class, res);
        assertEquals(new RespValue.BulkString("hello".getBytes(StandardCharsets.UTF_8)), ((ParseResult.Done) res).value());
    }

    @Test
    void testParseNullBulkString() {
        ByteBuffer buf = ByteBuffer.wrap("$-1\r\n".getBytes(StandardCharsets.US_ASCII));
        ParseResult res = RespParser.parse(buf);
        assertInstanceOf(ParseResult.Done.class, res);
        assertInstanceOf(RespValue.NullBulkString.class, ((ParseResult.Done) res).value());
    }

    @Test
    void testParseArray() {
        byte[] bytes = "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n".getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        ParseResult res = RespParser.parse(buf);
        assertInstanceOf(ParseResult.Done.class, res);

        var expected = new RespValue.Array(List.of(
                new RespValue.BulkString("SET".getBytes(StandardCharsets.UTF_8)),
                new RespValue.BulkString("a".getBytes(StandardCharsets.UTF_8)),
                new RespValue.BulkString("1".getBytes(StandardCharsets.UTF_8))
        ));
        assertEquals(expected, ((ParseResult.Done) res).value());
    }

    @Test
    void testParseNullArray() {
        ByteBuffer buf = ByteBuffer.wrap("*-1\r\n".getBytes(StandardCharsets.US_ASCII));
        ParseResult res = RespParser.parse(buf);
        assertInstanceOf(ParseResult.Done.class, res);
        assertInstanceOf(RespValue.NullArray.class, ((ParseResult.Done) res).value());
    }

    @Test
    void testParseInlineCommand() {
        ByteBuffer buf = ByteBuffer.wrap("PING\r\n".getBytes(StandardCharsets.UTF_8));
        ParseResult res = RespParser.parse(buf);
        assertInstanceOf(ParseResult.Done.class, res);

        var expected = new RespValue.Array(List.of(
                new RespValue.BulkString("PING".getBytes(StandardCharsets.UTF_8))
        ));
        assertEquals(expected, ((ParseResult.Done) res).value());
    }

    @Test
    void testParseInlineCommandWithArgs() {
        ByteBuffer buf = ByteBuffer.wrap("SET   key   value\r\n".getBytes(StandardCharsets.UTF_8));
        ParseResult res = RespParser.parse(buf);
        assertInstanceOf(ParseResult.Done.class, res);

        var expected = new RespValue.Array(List.of(
                new RespValue.BulkString("SET".getBytes(StandardCharsets.UTF_8)),
                new RespValue.BulkString("key".getBytes(StandardCharsets.UTF_8)),
                new RespValue.BulkString("value".getBytes(StandardCharsets.UTF_8))
        ));
        assertEquals(expected, ((ParseResult.Done) res).value());
    }

    @Test
    void testPipeliningMultipleCommandsInOneBuffer() {
        byte[] batch = ("*1\r\n$4\r\nPING\r\n" + "*1\r\n$4\r\nPING\r\n").getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.wrap(batch);

        ParseResult r1 = RespParser.parse(buf);
        assertInstanceOf(ParseResult.Done.class, r1);

        ParseResult r2 = RespParser.parse(buf);
        assertInstanceOf(ParseResult.Done.class, r2);

        assertFalse(buf.hasRemaining());
    }

    @Test
    void testSplitPacketAtEverySingleByteOffset() {
        byte[] commandBytes = "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n".getBytes(StandardCharsets.UTF_8);

        // Feed prefix [0, cutPoint) and assert NEED_MORE, without changing position
        for (int cut = 1; cut < commandBytes.length; cut++) {
            ByteBuffer buf = ByteBuffer.allocate(commandBytes.length * 2);
            buf.put(commandBytes, 0, cut);
            buf.flip();

            int initialPos = buf.position();
            ParseResult result = RespParser.parse(buf);
            assertEquals(ParseResult.NEED_MORE, result, "Should return NEED_MORE at cut point " + cut);
            assertEquals(initialPos, buf.position(), "Buffer position must not change on NEED_MORE");

            // Now append the rest of the bytes
            buf.compact();
            buf.put(commandBytes, cut, commandBytes.length - cut);
            buf.flip();

            ParseResult completeResult = RespParser.parse(buf);
            assertInstanceOf(ParseResult.Done.class, completeResult);
        }
    }

    @Test
    void testGarbageInputThrowsProtocolException() {
        ByteBuffer buf = ByteBuffer.wrap("*abc\r\n".getBytes(StandardCharsets.UTF_8));
        assertThrows(ProtocolException.class, () -> RespParser.parse(buf));
    }
}

