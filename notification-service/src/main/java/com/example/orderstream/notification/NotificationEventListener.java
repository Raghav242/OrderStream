package com.example.orderstream.notification;

import com.example.orderstream.events.OrderCancelledEvent;
import com.example.orderstream.events.OrderConfirmedEvent;
import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.FailureSimulator;
import com.example.orderstream.kafka.PermanentEventException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.adapter.ConsumerRecordMetadata;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Simulates notifying the customer of the final order status. */
@Component
@KafkaListener(
        topics = {Topics.ORDERS_CONFIRMED, Topics.ORDERS_CANCELLED},
        clientIdPrefix = "${app.instance-id}"
)
public class NotificationEventListener {

    public record Notification(String orderId, String message, Instant sentAt) {
    }

    private static final Logger log = LoggerFactory.getLogger(NotificationEventListener.class);

    private final List<Notification> sent = new CopyOnWriteArrayList<>();
    private final FailureSimulator failureSimulator;
    private final String instanceId;

    public NotificationEventListener(FailureSimulator failureSimulator, @Value("${app.instance-id}") String instanceId) {
        this.failureSimulator = failureSimulator;
        this.instanceId = instanceId;
    }

    @KafkaHandler
    public void on(OrderConfirmedEvent event,
                   @Header(KafkaHeaders.RECEIVED_KEY) String key, ConsumerRecordMetadata meta) {
        logReceived(event, key, meta);
        failureSimulator.apply(event.orderId(), event.eventId());
        send(event.orderId(), "Your order " + event.orderId() + " for " + event.quantity()
                + " x " + event.product() + " is confirmed.");
    }

    @KafkaHandler
    public void on(OrderCancelledEvent event,
                   @Header(KafkaHeaders.RECEIVED_KEY) String key, ConsumerRecordMetadata meta) {
        logReceived(event, key, meta);
        failureSimulator.apply(event.orderId(), event.eventId());
        send(event.orderId(), "Your order " + event.orderId() + " was cancelled: " + event.reason());
    }

    @KafkaHandler(isDefault = true)
    public void unexpected(Object event) {
        // A valid event on the wrong topic is a contract violation: retrying cannot fix it.
        throw new PermanentEventException("Unexpected event type " + event.getClass().getSimpleName());
    }

    public List<Notification> sent() {
        return List.copyOf(sent);
    }

    private void send(String orderId, String message) {
        sent.add(new Notification(orderId, message, Instant.now()));
        log.info("[NOTIFICATION] instance={} {}", instanceId, message);
    }

    private void logReceived(OrderEvent event, String key, ConsumerRecordMetadata meta) {
        log.info("[RECEIVED] instance={} topic={} type={} key={} partition={} offset={}",
                instanceId, meta.topic(), event.getClass().getSimpleName(), key,
                meta.partition(), meta.offset());
    }
}
