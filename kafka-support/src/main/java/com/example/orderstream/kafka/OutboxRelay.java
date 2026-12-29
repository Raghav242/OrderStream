package com.example.orderstream.kafka;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Publishes the outbox to Kafka and is the service's only transactional
 * producer.
 *
 * <p>Every poll, inside one database transaction:
 * <ol>
 *   <li>take a per-schema advisory lock, so only one instance of the service
 *       publishes at a time and events leave in outbox order;</li>
 *   <li>send the oldest unpublished rows in one <b>Kafka transaction</b>, so a
 *       batch becomes visible to {@code read_committed} consumers all at once
 *       or not at all;</li>
 *   <li>mark the rows published.</li>
 * </ol>
 * If Kafka is unavailable the rows stay unpublished and are retried on the next
 * poll. If the process dies after the Kafka commit but before the database
 * commit, the batch is sent again; consumers drop the copies by eventId.
 */
@Component
public class OutboxRelay implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    record PendingEvent(long id, String eventId, String orderId, String eventType, String topic, String payload) {
    }

    private final DefaultKafkaProducerFactory<String, byte[]> producerFactory;
    private final KafkaTemplate<String, byte[]> kafka;
    private final JdbcClient jdbc;
    private final TransactionTemplate transactionTemplate;
    private final String instanceId;
    private final int batchSize;

    public OutboxRelay(ProducerFactory<?, ?> producerFactory,
                       JdbcClient jdbc,
                       PlatformTransactionManager transactionManager,
                       MeterRegistry meterRegistry,
                       @Value("${app.instance-id}") String instanceId,
                       @Value("${orderstream.outbox.batch-size:100}") int batchSize) {
        // Same client settings as Spring Boot's producer (acks=all, idempotence),
        // plus a transactional.id unique to this instance.
        this.producerFactory = new DefaultKafkaProducerFactory<>(
                new HashMap<>(producerFactory.getConfigurationProperties()),
                new StringSerializer(), new ByteArraySerializer());
        this.producerFactory.setConfigureSerializers(false);
        this.producerFactory.setTransactionIdPrefix(instanceId + "-outbox-");
        this.kafka = new KafkaTemplate<>(this.producerFactory);
        this.jdbc = jdbc;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.instanceId = instanceId;
        this.batchSize = batchSize;
        Gauge.builder("orderstream.outbox.pending", this, OutboxRelay::pendingCount)
                .description("Outbox events not yet published to Kafka")
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${orderstream.outbox.poll-interval:200ms}")
    public void publishPending() {
        try {
            transactionTemplate.executeWithoutResult(status -> publishBatch());
        } catch (RuntimeException ex) {
            log.warn("[OUTBOX] instance={} publish failed; events stay in the outbox and will be retried: {}",
                    instanceId, ex.getMessage());
        }
    }

    private void publishBatch() {
        boolean locked = jdbc.sql("SELECT pg_try_advisory_xact_lock(hashtext(current_schema() || '.outbox'))")
                .query(Boolean.class).single();
        if (!locked) {
            return;
        }
        List<PendingEvent> pending = jdbc.sql("""
                        SELECT id, event_id, order_id, event_type, topic, payload
                        FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT :limit
                        """)
                .param("limit", batchSize)
                .query(PendingEvent.class).list();
        if (pending.isEmpty()) {
            return;
        }

        List<RecordMetadata> results = publishInTransaction(pending.stream()
                .map(event -> new ProducerRecord<>(event.topic(), event.orderId(),
                        event.payload().getBytes(StandardCharsets.UTF_8)))
                .toList());

        for (int i = 0; i < pending.size(); i++) {
            PendingEvent event = pending.get(i);
            RecordMetadata metadata = results.get(i);
            jdbc.sql("""
                            UPDATE outbox SET published_at = now(), published_partition = :partition,
                                              published_offset = :offset
                            WHERE id = :id
                            """)
                    .param("partition", metadata.partition())
                    .param("offset", metadata.offset())
                    .param("id", event.id())
                    .update();
            log.info("[PUBLISHED] instance={} topic={} type={} key={} partition={} offset={}",
                    instanceId, event.topic(), event.eventType(), event.orderId(),
                    metadata.partition(), metadata.offset());
        }
    }

    /** Sends the records in one Kafka transaction and returns their metadata, in order. */
    public List<RecordMetadata> publishInTransaction(List<ProducerRecord<String, byte[]>> records) {
        return kafka.executeInTransaction(operations -> {
            List<CompletableFuture<SendResult<String, byte[]>>> sends = records.stream()
                    .map(operations::send)
                    .toList();
            operations.flush();
            return sends.stream().map(send -> send.join().getRecordMetadata()).toList();
        });
    }

    /**
     * Kafka transactions demonstration: writes the record inside a transaction
     * and then aborts it. The record occupies an offset in the log, but
     * {@code read_committed} consumers (all services) never receive it.
     */
    public RecordMetadata publishAndAbort(ProducerRecord<String, byte[]> record) {
        AtomicReference<RecordMetadata> written = new AtomicReference<>();
        try {
            kafka.executeInTransaction(operations -> {
                written.set(operations.send(record).join().getRecordMetadata());
                throw new IllegalStateException("Aborting the demonstration transaction");
            });
        } catch (IllegalStateException expected) {
            log.info("[TX-DEMO] instance={} aborted transaction for topic={} key={} partition={} offset={}",
                    instanceId, record.topic(), record.key(),
                    written.get().partition(), written.get().offset());
        }
        return written.get();
    }

    private double pendingCount() {
        try {
            return jdbc.sql("SELECT count(*) FROM outbox WHERE published_at IS NULL")
                    .query(Long.class).single();
        } catch (RuntimeException ex) {
            return Double.NaN;
        }
    }

    @Override
    public void destroy() {
        producerFactory.destroy();
    }
}
