package com.example.orderstream.order;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Collection;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    /** Places an order. Returns 202 with the PENDING order; the saga completes asynchronously. */
    @PostMapping
    public CompletableFuture<ResponseEntity<Order>> createOrder(@RequestBody CreateOrderRequest request) {
        return orderService.create(request)
                .thenApply(order -> ResponseEntity.accepted().body(order));
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<Order> getOrder(@PathVariable String orderId) {
        return ResponseEntity.of(orderService.find(orderId));
    }

    @GetMapping
    public Collection<Order> getOrders() {
        return orderService.findAll();
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<String> badRequest(IllegalArgumentException ex) {
        return ResponseEntity.badRequest().body(ex.getMessage());
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<String> conflict(IllegalStateException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(ex.getMessage());
    }
}
