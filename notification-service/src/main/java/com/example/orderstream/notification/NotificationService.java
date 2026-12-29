package com.example.orderstream.notification;

import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.kafka.ProcessedEvents;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.listener.adapter.ConsumerRecordMetadata;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.List;

/** Records the (simulated) customer notification for each final order status, once per event. */
@Service
public class NotificationService {

    public record Notification(long id, String eventId, String orderId, String message, OffsetDateTime sentAt) {
    }

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final JdbcClient jdbc;
    private final ProcessedEvents processedEvents;
    private final String instanceId;

    public NotificationService(JdbcClient jdbc, ProcessedEvents processedEvents,
                               @Value("${app.instance-id}") String instanceId) {
        this.jdbc = jdbc;
        this.processedEvents = processedEvents;
        this.instanceId = instanceId;
    }

    @Transactional
    public void send(OrderEvent event, ConsumerRecordMetadata meta, String message) {
        if (!processedEvents.markProcessed(event, meta)) {
            return;
        }
        jdbc.sql("INSERT INTO notifications (event_id, order_id, message) VALUES (:eventId, :orderId, :message)")
                .param("eventId", event.eventId())
                .param("orderId", event.orderId())
                .param("message", message)
                .update();
        log.info("[NOTIFICATION] instance={} {}", instanceId, message);
    }

    public List<Notification> find(String orderId) {
        return jdbc.sql("""
                        SELECT id, event_id, order_id, message, sent_at FROM notifications
                        WHERE CAST(:orderId AS VARCHAR) IS NULL OR order_id = :orderId
                        ORDER BY id DESC LIMIT 500
                        """)
                .param("orderId", orderId)
                .query(Notification.class)
                .list();
    }
}
