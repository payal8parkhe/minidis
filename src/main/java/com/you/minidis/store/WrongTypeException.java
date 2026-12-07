package com.you.minidis.store;

/**
 * Thrown when a command operates on a key holding an incompatible Redis data type.
 */
public class WrongTypeException extends RuntimeException {

    public static final String MESSAGE = "WRONGTYPE Operation against a key holding the wrong kind of value";

    public WrongTypeException() {
        super(MESSAGE);
    }
}
