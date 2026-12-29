package com.example.orderstream.order;

import java.math.BigDecimal;
import java.time.OffsetDateTime;

public record Order(
        String orderId,
        String product,
        int quantity,
        BigDecimal amount,
        Status status,
        String reason,
        OffsetDateTime createdAt,
        OffsetDateTime updatedAt
) {

    public enum Status { PENDING, CONFIRMED, CANCELLED }
}
