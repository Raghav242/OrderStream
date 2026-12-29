package com.example.orderstream.order;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    /** Places an order. Returns 202 with the PENDING order; the saga completes asynchronously. */
    @PostMapping
    public ResponseEntity<Order> createOrder(@RequestBody CreateOrderRequest request) {
        return ResponseEntity.accepted().body(orderService.create(request));
    }

    /** Order counts by status, over all orders. */
    @GetMapping("/stats")
    public Map<Order.Status, Long> getStats() {
        return orderService.countByStatus();
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<Order> getOrder(@PathVariable String orderId) {
        return ResponseEntity.of(orderService.find(orderId));
    }

    /** All orders, newest first; {@code ?status=PENDING} lists workflows that have not finished. */
    @GetMapping
    public List<Order> getOrders(@RequestParam(required = false) Order.Status status) {
        return orderService.findAll(status);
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
