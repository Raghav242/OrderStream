package com.example.orderstream.payment;

import com.example.orderstream.events.InventoryReservedEvent;
import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.PaymentCompletedEvent;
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

/** Charges an order once its inventory is reserved. */
@Component
@KafkaListener(topics = Topics.INVENTORY_RESERVED, clientIdPrefix = "${app.instance-id}")
public class PaymentEventListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventListener.class);

    private final PaymentService paymentService;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final FailureSimulator failureSimulator;
    private final String instanceId;

    public PaymentEventListener(FailureSimulator failureSimulator, PaymentService paymentService,
                                KafkaTemplate<String, OrderEvent> kafkaTemplate,
                                @Value("${app.instance-id}") String instanceId) {
        this.paymentService = paymentService;
        this.kafkaTemplate = kafkaTemplate;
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

        Payment payment = paymentService.charge(event.orderId(), event.amount());
        if (payment.status() == Payment.Status.COMPLETED) {
            log.info("[PAYMENT] instance={} charged {} for order {} ({})",
                    instanceId, payment.amount(), event.orderId(), payment.paymentId());
            publish(Topics.PAYMENTS_COMPLETED, new PaymentCompletedEvent(UUID.randomUUID().toString(),
                    event.orderId(), payment.paymentId(), payment.amount(), Instant.now()));
        } else {
            log.info("[PAYMENT] instance={} declined order {}: {}", instanceId, event.orderId(), payment.reason());
            publish(Topics.PAYMENTS_FAILED, new PaymentFailedEvent(UUID.randomUUID().toString(),
                    event.orderId(), payment.amount(), payment.reason(), Instant.now()));
        }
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
}
