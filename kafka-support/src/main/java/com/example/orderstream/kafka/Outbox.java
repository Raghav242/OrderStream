package com.example.orderstream.kafka;

import com.example.orderstream.events.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/**
 * Transactional outbox. Services never send saga events to Kafka directly:
 * they add them here in the same database transaction as the state change, and
 * {@link OutboxRelay} publishes them. An event is therefore published if and
 * only if its state change committed.
 */
@Component
public class Outbox {

    private static final Logger log = LoggerFactory.getLogger(Outbox.class);
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final JdbcClient jdbc;
    private final String instanceId;

    public Outbox(JdbcClient jdbc, @Value("${app.instance-id}") String instanceId) {
        this.jdbc = jdbc;
        this.instanceId = instanceId;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void add(String topic, OrderEvent event) {
        jdbc.sql("""
                        INSERT INTO outbox (event_id, order_id, event_type, topic, payload)
                        VALUES (:eventId, :orderId, :eventType, :topic, :payload)
                        """)
                .param("eventId", event.eventId())
                .param("orderId", event.orderId())
                .param("eventType", event.getClass().getSimpleName())
                .param("topic", topic)
                .param("payload", toJson(event))
                .update();
        log.info("[OUTBOX] instance={} queued topic={} type={} key={}",
                instanceId, topic, event.getClass().getSimpleName(), event.orderId());
    }

    /** The event's wire format: JSON with an {@code eventType} property. */
    public static String toJson(OrderEvent event) {
        return JSON.writeValueAsString(event);
    }
}
