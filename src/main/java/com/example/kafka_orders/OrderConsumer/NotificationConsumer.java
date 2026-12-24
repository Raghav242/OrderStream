package com.example.kafka_orders.OrderConsumer;

import com.example.kafka_orders.event.OrderCreatedEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class NotificationConsumer {

    @KafkaListener(
            topics = "orders.created",
            groupId = "notification-group"
    )
    public void sendNotification(OrderCreatedEvent event) {

        System.out.println(
                "[NOTIFICATION] Order received: "
                        + event.orderId()
        );
    }
}