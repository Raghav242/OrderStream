package com.example.orderstream.events;

import java.time.Instant;

/** Published by order-service to {@link Topics#ORDERS_CANCELLED} after inventory rejection or payment failure. */
public record OrderCancelledEvent(
        String eventId,
        String orderId,
        String reason,
        Instant occurredAt
) implements OrderEvent {
}
