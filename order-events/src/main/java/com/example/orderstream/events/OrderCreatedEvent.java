package com.example.orderstream.events;

import java.math.BigDecimal;
import java.time.Instant;

/** Published by order-service to {@link Topics#ORDERS_CREATED} when an order is placed. */
public record OrderCreatedEvent(
        String eventId,
        String orderId,
        String product,
        int quantity,
        BigDecimal amount,
        Instant occurredAt
) implements OrderEvent {
}
