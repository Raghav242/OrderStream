package com.example.orderstream.events;

import java.math.BigDecimal;
import java.time.Instant;

/** Published by payment-service to {@link Topics#PAYMENTS_FAILED}. Triggers the inventory release compensation. */
public record PaymentFailedEvent(
        String eventId,
        String orderId,
        BigDecimal amount,
        String reason,
        Instant occurredAt
) implements OrderEvent {
}
