package com.example.orderstream.payment;

import java.math.BigDecimal;

public record Payment(
        String paymentId,
        String orderId,
        BigDecimal amount,
        Status status,
        String reason
) {

    public enum Status { COMPLETED, FAILED }
}
