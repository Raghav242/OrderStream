package com.example.orderstream.kafka;

/**
 * Naming rule for dead-letter topics: one per source topic, with the same
 * partition count, e.g. {@code payments.failed} -> {@code payments.failed.DLT}.
 * A dead-lettered record keeps its source partition.
 */
public final class DeadLetterTopics {

    public static final String SUFFIX = ".DLT";

    public static String of(String sourceTopic) {
        return sourceTopic + SUFFIX;
    }

    private DeadLetterTopics() {
    }
}
