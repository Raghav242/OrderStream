package com.example.orderstream.kafka;

import com.example.orderstream.events.OrderEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.listener.adapter.ConsumerRecordMetadata;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotent consumer. Each handler calls {@link #markProcessed} first, in the
 * same database transaction as its business change. Because the row and the
 * change commit together, a redelivered event (after a retry, rebalance,
 * restart, replay or duplicate publish) is detected and skipped, and a failed
 * attempt leaves no row behind.
 */
@Component
public class ProcessedEvents {

    private static final Logger log = LoggerFactory.getLogger(ProcessedEvents.class);

    private final JdbcClient jdbc;
    private final Counter processed;
    private final Counter duplicates;
    private final String instanceId;

    public ProcessedEvents(JdbcClient jdbc, MeterRegistry meterRegistry,
                           @Value("${app.instance-id}") String instanceId) {
        this.jdbc = jdbc;
        this.processed = meterRegistry.counter("orderstream.events.processed");
        this.duplicates = meterRegistry.counter("orderstream.events.duplicates");
        this.instanceId = instanceId;
    }

    /**
     * Records the event as processed.
     *
     * @return false if it was already processed, in which case the caller must skip it
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean markProcessed(OrderEvent event, ConsumerRecordMetadata meta) {
        // A concurrent duplicate blocks on the primary key until the first
        // transaction ends, then inserts nothing.
        int inserted = jdbc.sql("""
                        INSERT INTO processed_events (event_id, order_id, event_type, topic, partition_id, offset_value)
                        VALUES (:eventId, :orderId, :eventType, :topic, :partition, :offset)
                        ON CONFLICT (event_id) DO NOTHING
                        """)
                .param("eventId", event.eventId())
                .param("orderId", event.orderId())
                .param("eventType", event.getClass().getSimpleName())
                .param("topic", meta.topic())
                .param("partition", meta.partition())
                .param("offset", meta.offset())
                .update();
        if (inserted == 0) {
            duplicates.increment();
            log.warn("[DUPLICATE] instance={} topic={} type={} key={} partition={} offset={} eventId={} already processed; skipped",
                    instanceId, meta.topic(), event.getClass().getSimpleName(), event.orderId(),
                    meta.partition(), meta.offset(), event.eventId());
            return false;
        }
        processed.increment();
        return true;
    }
}
