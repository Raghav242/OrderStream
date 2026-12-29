package com.example.orderstream.order;

import java.math.BigDecimal;

public record CreateOrderRequest(
        String orderId,
        String product,
        int quantity,
        BigDecimal amount
) {
}
