package com.example.orderstream.events;

import java.math.BigDecimal;
import java.time.Instant;

/** Published by inventory-service to {@link Topics#INVENTORY_RESERVED}. Carries the amount forward for payment-service. */
public record InventoryReservedEvent(
        String eventId,
        String orderId,
        String product,
        int quantity,
        BigDecimal amount,
        Instant occurredAt
) implements OrderEvent {
}
