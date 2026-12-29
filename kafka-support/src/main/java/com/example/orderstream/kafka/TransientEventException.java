package com.example.orderstream.kafka;

/**
 * A failure that may succeed on a later attempt (for example a dependency
 * timing out). The record is retried with backoff before it is dead-lettered.
 * Any other unclassified exception is treated the same way.
 */
public class TransientEventException extends RuntimeException {

    public TransientEventException(String message) {
        super(message);
    }
}
