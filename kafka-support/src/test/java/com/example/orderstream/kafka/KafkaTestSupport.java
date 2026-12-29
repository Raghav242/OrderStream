package com.example.orderstream.kafka;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/** Helpers for asserting saga output and dead-letter records against an embedded broker. */
public final class KafkaTestSupport {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private KafkaTestSupport() {
    }

    /** Waits for a record with the key on the topic, reading from the beginning. */
    public static ConsumerRecord<String, byte[]> awaitRecord(EmbeddedKafkaBroker broker, String topic, String key) {
        return findRecord(broker, topic, key, TIMEOUT)
                .orElseThrow(() -> new AssertionError("No record with key " + key + " on " + topic));
    }

    /** Counts records with the key on the topic, reading for {@code wait}. */
    public static int countRecords(EmbeddedKafkaBroker broker, String topic, String key, Duration wait) {
        return countRecords(broker, topic, key, wait, false);
    }

    /** As {@link #countRecords(EmbeddedKafkaBroker, String, String, Duration)}, optionally read_committed. */
    public static int countRecords(EmbeddedKafkaBroker broker, String topic, String key, Duration wait,
                                   boolean readCommitted) {
        Map<String, Object> props = KafkaTestUtils.consumerProps(broker, "test-" + UUID.randomUUID(), false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, readCommitted ? "read_committed" : "read_uncommitted");
        int count = 0;
        try (Consumer<String, byte[]> consumer =
                     new KafkaConsumer<>(props, new StringDeserializer(), new ByteArrayDeserializer())) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + wait.toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(250))) {
                    if (key.equals(record.key())) {
                        count++;
                    }
                }
            }
        }
        return count;
    }

    /** Waits until the condition holds. */
    public static void await(String description, java.util.function.BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("Timed out waiting for: " + description);
            }
            Thread.sleep(100);
        }
    }

    public static void assertNoRecord(EmbeddedKafkaBroker broker, String topic, String key, Duration wait) {
        findRecord(broker, topic, key, wait).ifPresent(record ->
                fail("Unexpected record with key " + key + " on " + topic + ": " + utf8(record.value())));
    }

    /** Sends raw bytes, bypassing the JSON serializer, e.g. to simulate a malformed event. */
    public static long sendRaw(EmbeddedKafkaBroker broker, String topic, int partition, String key, byte[] value)
            throws Exception {
        Map<String, Object> props = KafkaTestUtils.producerProps(broker);
        try (KafkaProducer<String, byte[]> producer =
                     new KafkaProducer<>(props, new StringSerializer(), new ByteArraySerializer())) {
            return producer.send(new ProducerRecord<>(topic, partition, key, value)).get().offset();
        }
    }

    /** Waits until the group has committed past {@code offset} on the partition. */
    public static void awaitCommittedPast(EmbeddedKafkaBroker broker, String group, String topic,
                                          int partition, long offset) throws Exception {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            OffsetAndMetadata committed =
                    KafkaTestUtils.getCurrentOffset(broker.getBrokersAsString(), group, topic, partition);
            if (committed != null && committed.offset() > offset) {
                return;
            }
            Thread.sleep(200);
        }
        fail(group + " did not commit past offset " + offset + " on " + topic + "-" + partition);
    }

    /**
     * Checks the failure metadata Spring adds to a dead-lettered record, and
     * that it kept the source partition.
     */
    public static void assertDeadLettered(ConsumerRecord<String, byte[]> dlt, String sourceTopic,
                                          int sourcePartition, long sourceOffset, String group,
                                          Class<? extends Exception> cause) {
        assertThat(dlt.topic()).isEqualTo(DeadLetterTopics.of(sourceTopic));
        assertThat(dlt.partition()).isEqualTo(sourcePartition);
        assertThat(header(dlt, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(sourceTopic);
        assertThat(ByteBuffer.wrap(rawHeader(dlt, KafkaHeaders.DLT_ORIGINAL_PARTITION)).getInt())
                .isEqualTo(sourcePartition);
        assertThat(ByteBuffer.wrap(rawHeader(dlt, KafkaHeaders.DLT_ORIGINAL_OFFSET)).getLong())
                .isEqualTo(sourceOffset);
        assertThat(header(dlt, KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP)).isEqualTo(group);
        assertThat(header(dlt, KafkaHeaders.DLT_EXCEPTION_FQCN) + " " + header(dlt, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN))
                .contains(cause.getName());
        assertThat(header(dlt, KafkaHeaders.DLT_EXCEPTION_MESSAGE)).isNotBlank();
        assertThat(header(dlt, KafkaHeaders.DLT_EXCEPTION_STACKTRACE)).isNotBlank();
        assertThat(header(dlt, KafkaErrorHandlingConfig.DLT_INSTANCE_HEADER)).isNotBlank();
    }

    public static String header(ConsumerRecord<?, ?> record, String name) {
        byte[] value = rawHeader(record, name);
        return value == null ? null : utf8(value);
    }

    public static String utf8(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static byte[] rawHeader(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : header.value();
    }

    private static Optional<ConsumerRecord<String, byte[]>> findRecord(EmbeddedKafkaBroker broker, String topic,
                                                                       String key, Duration wait) {
        Map<String, Object> props = KafkaTestUtils.consumerProps(broker, "test-" + UUID.randomUUID(), false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, byte[]> consumer =
                     new KafkaConsumer<>(props, new StringDeserializer(), new ByteArrayDeserializer())) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + wait.toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(250))) {
                    if (key.equals(record.key())) {
                        return Optional.of(record);
                    }
                }
            }
            return Optional.empty();
        }
    }
}
