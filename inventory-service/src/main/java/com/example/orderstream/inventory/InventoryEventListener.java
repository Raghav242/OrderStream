package com.example.orderstream.inventory;

import com.example.orderstream.events.InventoryRejectedEvent;
import com.example.orderstream.events.InventoryReleasedEvent;
import com.example.orderstream.events.InventoryReservedEvent;
import com.example.orderstream.events.OrderCreatedEvent;
import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.PaymentFailedEvent;
import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.FailureSimulator;
import com.example.orderstream.kafka.PermanentEventException;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.adapter.ConsumerRecordMetadata;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * Reserves stock for new orders and releases it again when payment fails
 * (the saga's compensating action).
 */
@Component
@KafkaListener(
        topics = {Topics.ORDERS_CREATED, Topics.PAYMENTS_FAILED},
        clientIdPrefix = "${app.instance-id}"
)
public class InventoryEventListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventListener.class);

    private final InventoryService inventoryService;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final FailureSimulator failureSimulator;
    private final String instanceId;

    public InventoryEventListener(FailureSimulator failureSimulator, InventoryService inventoryService,
                                  KafkaTemplate<String, OrderEvent> kafkaTemplate,
                                  @Value("${app.instance-id}") String instanceId) {
        this.inventoryService = inventoryService;
        this.kafkaTemplate = kafkaTemplate;
        this.failureSimulator = failureSimulator;
        this.instanceId = instanceId;
    }

    @KafkaHandler
    public void on(OrderCreatedEvent event,
                   @Header(KafkaHeaders.RECEIVED_KEY) String key, ConsumerRecordMetadata meta) {
        logReceived(event, key, meta);
        failureSimulator.apply(event.orderId(), event.eventId());

        inventoryService.reserve(event.orderId(), event.product(), event.quantity())
                .ifPresentOrElse(reason -> {
                    log.info("[INVENTORY] instance={} rejected order {}: {}", instanceId, event.orderId(), reason);
                    publish(Topics.INVENTORY_REJECTED, new InventoryRejectedEvent(UUID.randomUUID().toString(),
                            event.orderId(), event.product(), event.quantity(), reason, Instant.now()));
                }, () -> {
                    log.info("[INVENTORY] instance={} reserved {} x {} for order {} (available now {})",
                            instanceId, event.quantity(), event.product(), event.orderId(),
                            inventoryService.available(event.product()));
                    publish(Topics.INVENTORY_RESERVED, new InventoryReservedEvent(UUID.randomUUID().toString(),
                            event.orderId(), event.product(), event.quantity(), event.amount(), Instant.now()));
                });
    }

    @KafkaHandler
    public void on(PaymentFailedEvent event,
                   @Header(KafkaHeaders.RECEIVED_KEY) String key, ConsumerRecordMetadata meta) {
        logReceived(event, key, meta);
        failureSimulator.apply(event.orderId(), event.eventId());

        // Publish before releasing: if publishing fails, the reservation is still
        // there for the retried PaymentFailed event to release.
        inventoryService.reservation(event.orderId()).ifPresentOrElse(reservation -> {
            publish(Topics.INVENTORY_RELEASED, new InventoryReleasedEvent(UUID.randomUUID().toString(),
                    event.orderId(), reservation.product(), reservation.quantity(), Instant.now()));
            inventoryService.release(event.orderId());
            log.info("[INVENTORY] instance={} COMPENSATION released {} x {} for order {} (available now {})",
                    instanceId, reservation.quantity(), reservation.product(), event.orderId(),
                    inventoryService.available(reservation.product()));
        }, () -> log.warn("[INVENTORY] instance={} no reservation to release for order {}",
                instanceId, event.orderId()));
    }

    @KafkaHandler(isDefault = true)
    public void unexpected(Object event) {
        // A valid event on the wrong topic is a contract violation: retrying cannot fix it.
        throw new PermanentEventException("Unexpected event type " + event.getClass().getSimpleName());
    }

    /** Publishes and waits for the broker ack, so the input offset is committed only after the output is written. */
    private void publish(String topic, OrderEvent event) {
        RecordMetadata metadata = kafkaTemplate.send(topic, event.orderId(), event).join().getRecordMetadata();
        log.info("[PUBLISHED] instance={} topic={} type={} key={} partition={} offset={}",
                instanceId, topic, event.getClass().getSimpleName(), event.orderId(),
                metadata.partition(), metadata.offset());
    }

    private void logReceived(OrderEvent event, String key, ConsumerRecordMetadata meta) {
        log.info("[RECEIVED] instance={} topic={} type={} key={} partition={} offset={}",
                instanceId, meta.topic(), event.getClass().getSimpleName(), key,
                meta.partition(), meta.offset());
    }
}
