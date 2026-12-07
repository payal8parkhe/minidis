package com.you.minidis.protocol;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

public sealed interface RespValue permits
        RespValue.SimpleString,
        RespValue.Error,
        RespValue.IntegerNumber,
        RespValue.BulkString,
        RespValue.NullBulkString,
        RespValue.Array,
        RespValue.NullArray {

    byte[] serialize();

    // 1. Simple String: +OK\r\n
    record SimpleString(String value) implements RespValue {
        @Override
        public byte[] serialize() {
            return ("+" + value + "\r\n").getBytes(StandardCharsets.UTF_8);
        }
    }

    // 2. Error: -ERR message\r\n
    record Error(String message) implements RespValue {
        @Override
        public byte[] serialize() {
            return ("-" + message + "\r\n").getBytes(StandardCharsets.UTF_8);
        }
    }

    // 3. Integer: :1000\r\n
    record IntegerNumber(long value) implements RespValue {
        @Override
        public byte[] serialize() {
            return (":" + value + "\r\n").getBytes(StandardCharsets.US_ASCII);
        }
    }

    // 4. Bulk String: $5\r\nhello\r\n
    record BulkString(byte[] data) implements RespValue {
        private static final byte[] EMPTY = new byte[0];

        public BulkString {
            data = (data == null) ? EMPTY : data;
        }

        /**
         * Returns a defensive copy for external callers.
         */
        @Override
        public byte[] data() {
            return data.clone();
        }

        /**
         * Zero-copy read-only accessor for internal encoders and command dispatchers.
         * Callers MUST NOT mutate the returned array.
         */
        public byte[] rawBytes() {
            return data;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof BulkString that)) return false;
            return Arrays.equals(data, that.data);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(data);
        }

        @Override
        public String toString() {
            return "BulkString[" + new String(data, StandardCharsets.UTF_8) + "]";
        }

        @Override
        public byte[] serialize() {
            byte[] header = ("$" + data.length + "\r\n").getBytes(StandardCharsets.US_ASCII);
            byte[] result = new byte[header.length + data.length + 2];
            System.arraycopy(header, 0, result, 0, header.length);
            System.arraycopy(data, 0, result, header.length, data.length);
            result[result.length - 2] = '\r';
            result[result.length - 1] = '\n';
            return result;
        }
    }

    // 5. Null Bulk String: $-1\r\n
    record NullBulkString() implements RespValue {
        private static final byte[] WIRE = "$-1\r\n".getBytes(StandardCharsets.US_ASCII);

        @Override
        public byte[] serialize() {
            return WIRE.clone();
        }
    }

    // 6. Array: *2\r\n...
    record Array(List<RespValue> elements) implements RespValue {
        public Array {
            elements = List.copyOf(elements);
        }

        @Override
        public byte[] serialize() {
            return RespEncoder.toBytes(this);
        }
    }

    // 7. Null Array: *-1\r\n
    record NullArray() implements RespValue {
        private static final byte[] WIRE = "*-1\r\n".getBytes(StandardCharsets.US_ASCII);

        @Override
        public byte[] serialize() {
            return WIRE.clone();
        }
    }
}
