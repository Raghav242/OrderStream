package com.example.orderstream.payment;

import com.example.orderstream.events.InventoryReservedEvent;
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

/** Charges an order once its inventory is reserved. */
@Component
@KafkaListener(topics = Topics.INVENTORY_RESERVED, clientIdPrefix = "${app.instance-id}")
public class PaymentEventListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventListener.class);

    private final PaymentService paymentService;
    private final FailureSimulator failureSimulator;
    private final String instanceId;

    public PaymentEventListener(PaymentService paymentService, FailureSimulator failureSimulator,
                                @Value("${app.instance-id}") String instanceId) {
        this.paymentService = paymentService;
        this.failureSimulator = failureSimulator;
        this.instanceId = instanceId;
    }

    @KafkaHandler
    public void on(InventoryReservedEvent event,
                   @Header(KafkaHeaders.RECEIVED_KEY) String key, ConsumerRecordMetadata meta) {
        log.info("[RECEIVED] instance={} topic={} type={} key={} partition={} offset={}",
                instanceId, meta.topic(), event.getClass().getSimpleName(), key,
                meta.partition(), meta.offset());
        failureSimulator.apply(event.orderId(), event.eventId());
        paymentService.onInventoryReserved(event, meta);
    }

    @KafkaHandler(isDefault = true)
    public void unexpected(Object event) {
        // A valid event on the wrong topic is a contract violation: retrying cannot fix it.
        throw new PermanentEventException("Unexpected event type " + event.getClass().getSimpleName());
    }
}
