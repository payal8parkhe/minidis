package com.you.minidis.protocol;

/**
 * Thrown when incoming data violates the RESP protocol specification.
 */
public class ProtocolException extends RuntimeException {
    public ProtocolException(String message) {
        super(message);
    }

    public ProtocolException(String message, Throwable cause) {
        super(message, cause);
    }
}

