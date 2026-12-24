package com.example.kafka_orders.controller;

import com.example.kafka_orders.OrderProducer.OrderProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderProducer orderProducer;

    public OrderController(OrderProducer orderProducer) {
        this.orderProducer = orderProducer;
    }

    @PostMapping("/{orderId}")
    public ResponseEntity<String> createOrder(
            @PathVariable String orderId) {

        orderProducer.sendOrder(orderId);

        return ResponseEntity.accepted()
                .body("Order submitted: " + orderId);
    }
}
