package com.example.orderstream.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Lists and replays this service's dead-lettered records.
 *
 * <p>A DLT can hold failures from several consumer groups (two services consume
 * {@code payments.failed}), so a service only sees and replays records whose
 * {@code kafka_dlt-original-consumer-group} header is its own group.
 *
 * <p>Replay sends the original key, payload and headers back to the source
 * topic and partition, without the DLT failure headers. Each DLT record is
 * replayed at most once: the replay is recorded in {@code dlt_replays} in the
 * same database transaction that sends it. Other groups that already processed
 * the event skip the replayed copy by eventId.
 */
@Service
public class DeadLetterReplayService {

    public static final String REPLAYED_FROM_HEADER = "orderstream_replayed-from";

    private static final Logger log = LoggerFactory.getLogger(DeadLetterReplayService.class);
    private static final Duration READ_TIMEOUT = Duration.ofSeconds(10);

    public record DeadLetter(String dltTopic, int partition, long offset, String key,
                             String originalTopic, Integer originalPartition, Long originalOffset,
                             String consumerGroup, String exception, String exceptionMessage,
                             String failedInstance, Instant deadLetteredAt, String payload, boolean replayed) {
    }

    public record ReplayResult(String dltTopic, int dltPartition, long dltOffset, String key, String status,
                               String targetTopic, Integer targetPartition, Long targetOffset, String error) {
    }

    private final ConsumerFactory<?, ?> consumerFactory;
    private final OutboxRelay publisher;
    private final JdbcClient jdbc;
    private final TransactionTemplate transactionTemplate;
    private final String group;
    private final String instanceId;
    private final Counter replayed;

    public DeadLetterReplayService(ConsumerFactory<?, ?> consumerFactory, OutboxRelay publisher, JdbcClient jdbc,
                                   PlatformTransactionManager transactionManager, MeterRegistry meterRegistry,
                                   @Value("${spring.kafka.consumer.group-id}") String group,
                                   @Value("${app.instance-id}") String instanceId) {
        this.consumerFactory = consumerFactory;
        this.publisher = publisher;
        this.jdbc = jdbc;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.group = group;
        this.instanceId = instanceId;
        this.replayed = meterRegistry.counter("orderstream.dlt.replayed");
    }

    /** Dead letters of this service's group for a source topic, oldest first. */
    public List<DeadLetter> list(String sourceTopic) {
        String dltTopic = DeadLetterTopics.of(sourceTopic);
        Set<String> done = replayedPositions(dltTopic);
        return ownRecords(dltTopic).stream()
                .map(record -> toDeadLetter(record, done.contains(record.partition() + ":" + record.offset())))
                .toList();
    }

    /**
     * Replays this group's unreplayed records of the source topic's DLT, or only
     * the one at {@code partition}/{@code offset} when both are given.
     */
    public List<ReplayResult> replay(String sourceTopic, Integer partition, Long offset) {
        String dltTopic = DeadLetterTopics.of(sourceTopic);
        List<ReplayResult> results = new ArrayList<>();
        for (ConsumerRecord<String, byte[]> record : ownRecords(dltTopic)) {
            if ((partition != null && record.partition() != partition)
                    || (offset != null && record.offset() != offset)) {
                continue;
            }
            results.add(replayOne(sourceTopic, record));
        }
        return results;
    }

    private ReplayResult replayOne(String sourceTopic, ConsumerRecord<String, byte[]> record) {
        String targetTopic = header(record, KafkaHeaders.DLT_ORIGINAL_TOPIC) != null
                ? header(record, KafkaHeaders.DLT_ORIGINAL_TOPIC) : sourceTopic;
        try {
            return transactionTemplate.execute(status -> {
                int claimed = jdbc.sql("""
                                INSERT INTO dlt_replays (dlt_topic, dlt_partition, dlt_offset, record_key)
                                VALUES (:topic, :partition, :offset, :key) ON CONFLICT DO NOTHING
                                """)
                        .param("topic", record.topic())
                        .param("partition", record.partition())
                        .param("offset", record.offset())
                        .param("key", record.key())
                        .update();
                if (claimed == 0) {
                    return result(record, "ALREADY_REPLAYED", targetTopic, null, null);
                }
                ProducerRecord<String, byte[]> copy = new ProducerRecord<>(targetTopic, record.partition(),
                        record.key(), record.value(), replayHeaders(record));
                RecordMetadata metadata = publisher.publishInTransaction(List.of(copy)).get(0);
                replayed.increment();
                log.info("[REPLAY] instance={} {}-{}@{} key={} -> {}-{}@{}", instanceId, record.topic(),
                        record.partition(), record.offset(), record.key(), targetTopic,
                        metadata.partition(), metadata.offset());
                return result(record, "REPLAYED", targetTopic, metadata.partition(), metadata.offset());
            });
        } catch (RuntimeException ex) {
            log.error("[REPLAY FAILED] instance={} {}-{}@{} key={}: {}", instanceId, record.topic(),
                    record.partition(), record.offset(), record.key(), ex.getMessage());
            return new ReplayResult(record.topic(), record.partition(), record.offset(), record.key(),
                    "FAILED", targetTopic, null, null, ex.getMessage());
        }
    }

    private List<ConsumerRecord<String, byte[]>> ownRecords(String dltTopic) {
        return readAll(dltTopic).stream()
                .filter(record -> group.equals(header(record, KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP)))
                .toList();
    }

    /** Reads the whole topic from the beginning with a group-less consumer. */
    private List<ConsumerRecord<String, byte[]>> readAll(String topic) {
        Map<String, Object> props = new HashMap<>(consumerFactory.getConfigurationProperties());
        props.remove(ConsumerConfig.GROUP_ID_CONFIG);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, instanceId + "-dlt-reader");

        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer =
                     new KafkaConsumer<>(props, new StringDeserializer(), new ByteArrayDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic, READ_TIMEOUT).stream()
                    .map(info -> new TopicPartition(topic, info.partition()))
                    .toList();
            if (partitions.isEmpty()) {
                return records;
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions, READ_TIMEOUT);
            long deadline = System.nanoTime() + READ_TIMEOUT.toNanos();
            while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))
                    && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
            }
        }
        return records;
    }

    private Set<String> replayedPositions(String dltTopic) {
        return jdbc.sql("SELECT dlt_partition, dlt_offset FROM dlt_replays WHERE dlt_topic = :topic")
                .param("topic", dltTopic)
                .query((rs, row) -> rs.getInt(1) + ":" + rs.getLong(2))
                .set();
    }

    private static RecordHeaders replayHeaders(ConsumerRecord<String, byte[]> record) {
        RecordHeaders headers = new RecordHeaders();
        for (Header header : record.headers()) {
            if (!header.key().startsWith("kafka_dlt-") && !header.key().startsWith("orderstream_dlt-")) {
                headers.add(header);
            }
        }
        headers.add(new RecordHeader(REPLAYED_FROM_HEADER,
                (record.topic() + "-" + record.partition() + "@" + record.offset()).getBytes(StandardCharsets.UTF_8)));
        return headers;
    }

    private static DeadLetter toDeadLetter(ConsumerRecord<String, byte[]> record, boolean replayed) {
        byte[] partition = rawHeader(record, KafkaHeaders.DLT_ORIGINAL_PARTITION);
        byte[] offset = rawHeader(record, KafkaHeaders.DLT_ORIGINAL_OFFSET);
        String cause = header(record, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN);
        return new DeadLetter(record.topic(), record.partition(), record.offset(), record.key(),
                header(record, KafkaHeaders.DLT_ORIGINAL_TOPIC),
                partition == null ? null : ByteBuffer.wrap(partition).getInt(),
                offset == null ? null : ByteBuffer.wrap(offset).getLong(),
                header(record, KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP),
                cause != null ? cause : header(record, KafkaHeaders.DLT_EXCEPTION_FQCN),
                header(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE),
                header(record, KafkaErrorHandlingConfig.DLT_INSTANCE_HEADER),
                Instant.ofEpochMilli(record.timestamp()),
                record.value() == null ? null : new String(record.value(), StandardCharsets.UTF_8),
                replayed);
    }

    private static ReplayResult result(ConsumerRecord<String, byte[]> record, String status, String targetTopic,
                                       Integer targetPartition, Long targetOffset) {
        return new ReplayResult(record.topic(), record.partition(), record.offset(), record.key(), status,
                targetTopic, targetPartition, targetOffset, null);
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        byte[] value = rawHeader(record, name);
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    private static byte[] rawHeader(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : header.value();
    }

    /** Distinct values, for summaries. */
    static Map<Boolean, Long> countByReplayed(List<DeadLetter> deadLetters) {
        return deadLetters.stream().collect(Collectors.partitioningBy(DeadLetter::replayed, Collectors.counting()));
    }
}
