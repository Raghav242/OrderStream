package com.example.orderstream.inventory;

import com.example.orderstream.events.OrderCreatedEvent;
import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.PaymentFailedEvent;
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

/**
 * Reserves stock for new orders and releases it again when payment fails
 * (the saga's compensating action). Each event is handled in one database
 * transaction by {@link InventoryService}.
 */
@Component
@KafkaListener(
        topics = {Topics.ORDERS_CREATED, Topics.PAYMENTS_FAILED},
        clientIdPrefix = "${app.instance-id}"
)
public class InventoryEventListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventListener.class);

    private final InventoryService inventoryService;
    private final FailureSimulator failureSimulator;
    private final String instanceId;

    public InventoryEventListener(FailureSimulator failureSimulator, InventoryService inventoryService,
                                  @Value("${app.instance-id}") String instanceId) {
        this.inventoryService = inventoryService;
        this.failureSimulator = failureSimulator;
        this.instanceId = instanceId;
    }

    @KafkaHandler
    public void on(OrderCreatedEvent event,
                   @Header(KafkaHeaders.RECEIVED_KEY) String key, ConsumerRecordMetadata meta) {
        logReceived(event, key, meta);
        failureSimulator.apply(event.orderId(), event.eventId());
        inventoryService.onOrderCreated(event, meta);
    }

    @KafkaHandler
    public void on(PaymentFailedEvent event,
                   @Header(KafkaHeaders.RECEIVED_KEY) String key, ConsumerRecordMetadata meta) {
        logReceived(event, key, meta);
        failureSimulator.apply(event.orderId(), event.eventId());
        inventoryService.onPaymentFailed(event, meta);
    }

    @KafkaHandler(isDefault = true)
    public void unexpected(Object event) {
        // A valid event on the wrong topic is a contract violation: retrying cannot fix it.
        throw new PermanentEventException("Unexpected event type " + event.getClass().getSimpleName());
    }

    private void logReceived(OrderEvent event, String key, ConsumerRecordMetadata meta) {
        log.info("[RECEIVED] instance={} topic={} type={} key={} partition={} offset={}",
                instanceId, meta.topic(), event.getClass().getSimpleName(), key,
                meta.partition(), meta.offset());
    }
}
