package com.example.orderstream.order;

import com.example.orderstream.events.InventoryRejectedEvent;
import com.example.orderstream.events.OrderCancelledEvent;
import com.example.orderstream.events.OrderConfirmedEvent;
import com.example.orderstream.events.OrderCreatedEvent;
import com.example.orderstream.events.PaymentCompletedEvent;
import com.example.orderstream.events.PaymentFailedEvent;
import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.Outbox;
import com.example.orderstream.kafka.ProcessedEvents;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.listener.adapter.ConsumerRecordMetadata;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Owns the orders table. An order starts PENDING and moves once to CONFIRMED
 * or CANCELLED. Every state change and the event announcing it commit in one
 * transaction (the event goes to the outbox).
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);
    private static final String COLUMNS = "order_id, product, quantity, amount, status, reason, created_at, updated_at";

    private final JdbcClient jdbc;
    private final Outbox outbox;
    private final ProcessedEvents processedEvents;
    private final String instanceId;

    public OrderService(JdbcClient jdbc, Outbox outbox, ProcessedEvents processedEvents,
                        @Value("${app.instance-id}") String instanceId) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.processedEvents = processedEvents;
        this.instanceId = instanceId;
    }

    /**
     * Stores a PENDING order and queues OrderCreated.
     *
     * @throws IllegalArgumentException if orderId is missing
     * @throws IllegalStateException    if the orderId is already used
     */
    @Transactional
    public Order create(CreateOrderRequest request) {
        if (request.orderId() == null || request.orderId().isBlank()) {
            throw new IllegalArgumentException("orderId is required");
        }
        int inserted = jdbc.sql("""
                        INSERT INTO orders (order_id, product, quantity, amount, status)
                        VALUES (:orderId, :product, :quantity, :amount, 'PENDING')
                        ON CONFLICT (order_id) DO NOTHING
                        """)
                .param("orderId", request.orderId())
                .param("product", request.product())
                .param("quantity", request.quantity())
                .param("amount", request.amount())
                .update();
        if (inserted == 0) {
            throw new IllegalStateException("Order " + request.orderId() + " already exists");
        }
        outbox.add(Topics.ORDERS_CREATED, new OrderCreatedEvent(UUID.randomUUID().toString(), request.orderId(),
                request.product(), request.quantity(), request.amount(), Instant.now()));
        return find(request.orderId()).orElseThrow();
    }

    @Transactional
    public void onPaymentCompleted(PaymentCompletedEvent event, ConsumerRecordMetadata meta) {
        if (processedEvents.markProcessed(event, meta)) {
            complete(event.orderId(), Order.Status.CONFIRMED, null).ifPresent(order ->
                    outbox.add(Topics.ORDERS_CONFIRMED, new OrderConfirmedEvent(UUID.randomUUID().toString(),
                            order.orderId(), order.product(), order.quantity(), order.amount(), Instant.now())));
        }
    }

    @Transactional
    public void onInventoryRejected(InventoryRejectedEvent event, ConsumerRecordMetadata meta) {
        if (processedEvents.markProcessed(event, meta)) {
            cancel(event.orderId(), "Inventory rejected: " + event.reason());
        }
    }

    @Transactional
    public void onPaymentFailed(PaymentFailedEvent event, ConsumerRecordMetadata meta) {
        if (processedEvents.markProcessed(event, meta)) {
            cancel(event.orderId(), "Payment failed: " + event.reason());
        }
    }

    public Optional<Order> find(String orderId) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM orders WHERE order_id = :orderId")
                .param("orderId", orderId)
                .query(Order.class)
                .optional();
    }

    public List<Order> findAll(Order.Status status) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM orders"
                        + " WHERE CAST(:status AS VARCHAR) IS NULL OR status = :status"
                        + " ORDER BY created_at DESC LIMIT 500")
                .param("status", status == null ? null : status.name())
                .query(Order.class)
                .list();
    }

    public Map<Order.Status, Long> countByStatus() {
        Map<Order.Status, Long> counts = new EnumMap<>(Order.Status.class);
        for (Order.Status status : Order.Status.values()) {
            counts.put(status, 0L);
        }
        jdbc.sql("SELECT status, count(*) FROM orders GROUP BY status")
                .query((rs, row) -> counts.put(Order.Status.valueOf(rs.getString(1)), rs.getLong(2)))
                .list();
        return counts;
    }

    private void cancel(String orderId, String reason) {
        complete(orderId, Order.Status.CANCELLED, reason).ifPresent(order ->
                outbox.add(Topics.ORDERS_CANCELLED, new OrderCancelledEvent(UUID.randomUUID().toString(),
                        orderId, reason, Instant.now())));
    }

    /** Moves a PENDING order to its final status; the row lock makes concurrent outcomes safe. */
    private Optional<Order> complete(String orderId, Order.Status status, String reason) {
        Optional<Order> updated = jdbc.sql("UPDATE orders SET status = :status, reason = :reason, updated_at = now()"
                        + " WHERE order_id = :orderId AND status = 'PENDING' RETURNING " + COLUMNS)
                .param("status", status.name())
                .param("reason", reason)
                .param("orderId", orderId)
                .query(Order.class)
                .optional();
        if (updated.isPresent()) {
            log.info("[ORDER] instance={} order {} PENDING -> {}{}", instanceId, orderId, status,
                    reason == null ? "" : " (" + reason + ")");
        } else {
            log.warn("[ORDER] instance={} order {} is {}; ignoring {}", instanceId, orderId,
                    find(orderId).map(order -> "already " + order.status()).orElse("unknown"), status);
        }
        return updated;
    }
}
