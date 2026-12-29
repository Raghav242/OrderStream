package com.example.orderstream.events;

import java.time.Instant;

/** Published by inventory-service to {@link Topics#INVENTORY_RELEASED} after compensating a failed payment. */
public record InventoryReleasedEvent(
        String eventId,
        String orderId,
        String product,
        int quantity,
        Instant occurredAt
) implements OrderEvent {
}
