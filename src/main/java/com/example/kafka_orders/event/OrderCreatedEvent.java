package com.example.kafka_orders.event;

import java.math.BigDecimal;

public record OrderCreatedEvent(
        String eventId,
        String orderId,
        String product,
        int quantity,
        BigDecimal amount,
        String createdAt
) {
}
