package com.example.orderstream.events;

import java.time.Instant;

/** Published by inventory-service to {@link Topics#INVENTORY_REJECTED} when stock cannot be reserved. */
public record InventoryRejectedEvent(
        String eventId,
        String orderId,
        String product,
        int quantity,
        String reason,
        Instant occurredAt
) implements OrderEvent {
}
