package com.example.kafka_orders.OrderProducer;

import com.example.kafka_orders.config.KafkaTopicConfig;
import com.example.kafka_orders.event.OrderCreatedEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class OrderProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);

    private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;
    private final String instanceId;

    public OrderProducer(
            KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate,
            @Value("${app.instance-id}") String instanceId) {
        this.kafkaTemplate = kafkaTemplate;
        this.instanceId = instanceId;
    }

    public CompletableFuture<OrderCreatedEvent> sendOrder(
            OrderCreatedEvent event) {

        // orderId is the message key: all events for the same order hash to
        // the same partition, so they are consumed in the order they were sent.
        return kafkaTemplate.send(
                KafkaTopicConfig.ORDERS_CREATED,
                event.orderId(),
                event
        ).thenApply(result -> {

            RecordMetadata metadata = result.getRecordMetadata();
            log.info("[PRODUCER] instance={} key={} partition={} offset={} eventId={}",
                    instanceId, event.orderId(), metadata.partition(),
                    metadata.offset(), event.eventId());

            return event;
        });
    }
}
