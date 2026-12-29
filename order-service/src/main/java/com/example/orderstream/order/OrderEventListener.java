package com.example.orderstream.order;

import com.example.orderstream.events.InventoryRejectedEvent;
import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.PaymentCompletedEvent;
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
 * Ends the saga: confirms the order after payment, cancels it after an
 * inventory rejection or a payment failure. Each event type is routed to its
 * own handler by its deserialized class.
 */
@Component
@KafkaListener(
        topics = {Topics.INVENTORY_REJECTED, Topics.PAYMENTS_COMPLETED, Topics.PAYMENTS_FAILED},
        clientIdPrefix = "${app.instance-id}"
)
public class OrderEventListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);

    private final OrderService orderService;
    private final FailureSimulator failureSimulator;
    private final String instanceId;

    public OrderEventListener(FailureSimulator failureSimulator, OrderService orderService, @Value("${app.instance-id}") String instanceId) {
        this.orderService = orderService;
        this.failureSimulator = failureSimulator;
        this.instanceId = instanceId;
    }

    @KafkaHandler
    public void on(InventoryRejectedEvent event,
                   @Header(KafkaHeaders.RECEIVED_KEY) String key, ConsumerRecordMetadata meta) {
        logReceived(event, key, meta);
        failureSimulator.apply(event.orderId(), event.eventId());
        orderService.cancel(event.orderId(), "Inventory rejected: " + event.reason());
    }

    @KafkaHandler
    public void on(PaymentCompletedEvent event,
                   @Header(KafkaHeaders.RECEIVED_KEY) String key, ConsumerRecordMetadata meta) {
        logReceived(event, key, meta);
        failureSimulator.apply(event.orderId(), event.eventId());
        orderService.confirm(event.orderId());
    }

    @KafkaHandler
    public void on(PaymentFailedEvent event,
                   @Header(KafkaHeaders.RECEIVED_KEY) String key, ConsumerRecordMetadata meta) {
        logReceived(event, key, meta);
        failureSimulator.apply(event.orderId(), event.eventId());
        orderService.cancel(event.orderId(), "Payment failed: " + event.reason());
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
