package com.example.kafka_orders.OrderConsumer;

import com.example.kafka_orders.event.OrderCreatedEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class PaymentConsumer {

    @KafkaListener(
            topics = "orders.created",
            groupId = "payment-group"
    )
    public void processPayment(OrderCreatedEvent event) {

        System.out.println(
                "[PAYMENT] Processing $" + event.amount()
                        + " for order " + event.orderId()
        );
    }
}