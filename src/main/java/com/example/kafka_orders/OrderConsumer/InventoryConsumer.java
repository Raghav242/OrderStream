package com.example.kafka_orders.OrderConsumer;

import com.example.kafka_orders.event.OrderCreatedEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class InventoryConsumer {

    @KafkaListener(
            topics = "orders.created",
            groupId = "inventory-group"
    )
    public void updateInventory(OrderCreatedEvent event) {

        System.out.println(
                "[INVENTORY] Reserving " + event.quantity()
                        + " units of " + event.product()
                        + " for order " + event.orderId()
        );
    }
}