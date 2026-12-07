package com.you.minidis.protocol;

/**
 * Result of parsing a slice of bytes from a ByteBuffer.
 */
public sealed interface ParseResult permits ParseResult.Done, ParseResult.NeedMore {

    ParseResult NEED_MORE = new NeedMore();

    record Done(RespValue value) implements ParseResult {}

    record NeedMore() implements ParseResult {}

    static ParseResult done(RespValue value) {
        return new Done(value);
    }
}
