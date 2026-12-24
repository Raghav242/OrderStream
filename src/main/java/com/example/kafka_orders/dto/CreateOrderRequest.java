package com.example.kafka_orders.dto;

import java.math.BigDecimal;

public record CreateOrderRequest(
        String orderId,
        String product,
        int quantity,
        BigDecimal amount
) {
}