package com.example.kafka_orders.OrderConsumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class OrderConsumer {

    @KafkaListener(
            topics = "orders",
            groupId = "order-consumer-group"
    )
    public void consumeOrder(String message) {

        System.out.println("Received: " + message);

    }
}