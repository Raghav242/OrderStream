package com.example.kafka_orders.OrderProducer;

import com.example.kafka_orders.event.OrderCreatedEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class OrderProducer {

    private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;

    public OrderProducer(
            KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<OrderCreatedEvent> sendOrder(
            OrderCreatedEvent event) {

        return kafkaTemplate.send(
                "orders.created",
                event.orderId(),
                event
        ).thenApply(result -> {

            System.out.println("Published order: " + event.orderId());

            System.out.println("Partition: "
                    + result.getRecordMetadata().partition());

            System.out.println("Offset: "
                    + result.getRecordMetadata().offset());

            return event;
        });
    }
}
