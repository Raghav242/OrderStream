package com.example.orderstream.events;

import java.math.BigDecimal;
import java.time.Instant;

/** Published by payment-service to {@link Topics#PAYMENTS_COMPLETED}. */
public record PaymentCompletedEvent(
        String eventId,
        String orderId,
        String paymentId,
        BigDecimal amount,
        Instant occurredAt
) implements OrderEvent {
}
