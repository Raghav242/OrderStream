package com.example.orderstream.payment;

import java.math.BigDecimal;
import java.time.OffsetDateTime;

public record Payment(
        String paymentId,
        String orderId,
        BigDecimal amount,
        Status status,
        String reason,
        OffsetDateTime createdAt
) {

    public enum Status { COMPLETED, FAILED }
}
