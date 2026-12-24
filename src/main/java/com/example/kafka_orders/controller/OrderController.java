package com.example.kafka_orders.controller;


import com.example.kafka_orders.dto.CreateOrderRequest;
import com.example.kafka_orders.event.OrderCreatedEvent;
import com.example.kafka_orders.OrderProducer.OrderProducer;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderProducer orderProducer;

    public OrderController(OrderProducer orderProducer) {
        this.orderProducer = orderProducer;
    }

    @PostMapping
    public CompletableFuture<ResponseEntity<OrderCreatedEvent>> createOrder(
            @RequestBody CreateOrderRequest request) {

        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID().toString(),
                request.orderId(),
                request.product(),
                request.quantity(),
                request.amount(),
                Instant.now().toString()
        );

        return orderProducer.sendOrder(event)
                .thenApply(publishedEvent ->
                        ResponseEntity.accepted().body(publishedEvent));
    }
}