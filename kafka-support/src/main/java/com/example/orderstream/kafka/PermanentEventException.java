package com.example.orderstream.kafka;

/**
 * A failure that retrying cannot fix (for example a contract violation).
 * The record goes to its dead-letter topic without retries.
 */
public class PermanentEventException extends RuntimeException {

    public PermanentEventException(String message) {
        super(message);
    }
}
