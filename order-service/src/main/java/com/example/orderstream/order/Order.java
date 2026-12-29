package com.example.orderstream.order;

import java.math.BigDecimal;

public record Order(
        String orderId,
        String product,
        int quantity,
        BigDecimal amount,
        Status status,
        String reason
) {

    public enum Status { PENDING, CONFIRMED, CANCELLED }

    Order withStatus(Status newStatus, String newReason) {
        return new Order(orderId, product, quantity, amount, newStatus, newReason);
    }
}
