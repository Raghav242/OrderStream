package com.example.orderstream.inventory;

import com.example.orderstream.events.InventoryRejectedEvent;
import com.example.orderstream.events.InventoryReleasedEvent;
import com.example.orderstream.events.InventoryReservedEvent;
import com.example.orderstream.events.OrderCreatedEvent;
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
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Stock and per-order reservations in PostgreSQL. A stock row is locked
 * ({@code SELECT ... FOR UPDATE}) while it is checked and changed, so
 * concurrent orders, instances and redeliveries cannot oversell or release
 * twice.
 */
@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    public record Reservation(String orderId, String product, int quantity, String status,
                              OffsetDateTime reservedAt, OffsetDateTime releasedAt) {
    }

    public record Snapshot(Map<String, Integer> stock, List<Reservation> reservations) {
    }

    private final JdbcClient jdbc;
    private final Outbox outbox;
    private final ProcessedEvents processedEvents;
    private final String instanceId;

    public InventoryService(JdbcClient jdbc, Outbox outbox, ProcessedEvents processedEvents,
                            @Value("${app.instance-id}") String instanceId) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.processedEvents = processedEvents;
        this.instanceId = instanceId;
    }

    @Transactional
    public void onOrderCreated(OrderCreatedEvent event, ConsumerRecordMetadata meta) {
        if (!processedEvents.markProcessed(event, meta)) {
            return;
        }
        if (reservation(event.orderId()).isPresent()) {
            log.warn("[INVENTORY] instance={} order {} already has a reservation; ignoring", instanceId, event.orderId());
            return;
        }
        reserve(event.orderId(), event.product(), event.quantity()).ifPresentOrElse(reason -> {
            log.info("[INVENTORY] instance={} rejected order {}: {}", instanceId, event.orderId(), reason);
            outbox.add(Topics.INVENTORY_REJECTED, new InventoryRejectedEvent(UUID.randomUUID().toString(),
                    event.orderId(), event.product(), event.quantity(), reason, Instant.now()));
        }, () -> {
            log.info("[INVENTORY] instance={} reserved {} x {} for order {} (available now {})",
                    instanceId, event.quantity(), event.product(), event.orderId(), available(event.product()));
            outbox.add(Topics.INVENTORY_RESERVED, new InventoryReservedEvent(UUID.randomUUID().toString(),
                    event.orderId(), event.product(), event.quantity(), event.amount(), Instant.now()));
        });
    }

    /** Compensation: returns the order's reserved stock after its payment failed. */
    @Transactional
    public void onPaymentFailed(PaymentFailedEvent event, ConsumerRecordMetadata meta) {
        if (!processedEvents.markProcessed(event, meta)) {
            return;
        }
        Optional<Reservation> reservation = jdbc.sql("""
                        SELECT order_id, product, quantity, status, reserved_at, released_at
                        FROM reservations WHERE order_id = :orderId AND status = 'RESERVED' FOR UPDATE
                        """)
                .param("orderId", event.orderId())
                .query(Reservation.class)
                .optional();
        if (reservation.isEmpty()) {
            log.warn("[INVENTORY] instance={} no reservation to release for order {}", instanceId, event.orderId());
            return;
        }
        Reservation held = reservation.get();
        jdbc.sql("UPDATE stock SET available = available + :quantity WHERE product = :product")
                .param("quantity", held.quantity())
                .param("product", held.product())
                .update();
        jdbc.sql("UPDATE reservations SET status = 'RELEASED', released_at = now() WHERE order_id = :orderId")
                .param("orderId", held.orderId())
                .update();
        log.info("[INVENTORY] instance={} COMPENSATION released {} x {} for order {} (available now {})",
                instanceId, held.quantity(), held.product(), held.orderId(), available(held.product()));
        outbox.add(Topics.INVENTORY_RELEASED, new InventoryReleasedEvent(UUID.randomUUID().toString(),
                held.orderId(), held.product(), held.quantity(), Instant.now()));
    }

    /**
     * Reserves stock for an order.
     *
     * @return empty if the stock was reserved, otherwise the rejection reason
     */
    @Transactional
    public Optional<String> reserve(String orderId, String product, int quantity) {
        Optional<Integer> available = jdbc.sql("SELECT available FROM stock WHERE product = :product FOR UPDATE")
                .param("product", product)
                .query(Integer.class)
                .optional();
        if (available.isEmpty()) {
            return Optional.of("Unknown product " + product);
        }
        if (quantity <= 0) {
            return Optional.of("Invalid quantity " + quantity);
        }
        if (quantity > available.get()) {
            return Optional.of("Insufficient stock for " + product
                    + ": requested " + quantity + ", available " + available.get());
        }
        jdbc.sql("UPDATE stock SET available = available - :quantity WHERE product = :product")
                .param("quantity", quantity)
                .param("product", product)
                .update();
        jdbc.sql("""
                        INSERT INTO reservations (order_id, product, quantity, status)
                        VALUES (:orderId, :product, :quantity, 'RESERVED')
                        """)
                .param("orderId", orderId)
                .param("product", product)
                .param("quantity", quantity)
                .update();
        return Optional.empty();
    }

    public Optional<Reservation> reservation(String orderId) {
        return jdbc.sql("""
                        SELECT order_id, product, quantity, status, reserved_at, released_at
                        FROM reservations WHERE order_id = :orderId
                        """)
                .param("orderId", orderId)
                .query(Reservation.class)
                .optional();
    }

    /** Up to 500 reservations, newest first, optionally only RESERVED or RELEASED. */
    public List<Reservation> reservations(String status) {
        return jdbc.sql("""
                        SELECT order_id, product, quantity, status, reserved_at, released_at
                        FROM reservations WHERE CAST(:status AS VARCHAR) IS NULL OR status = :status
                        ORDER BY reserved_at DESC LIMIT 500
                        """)
                .param("status", status)
                .query(Reservation.class)
                .list();
    }

    public int available(String product) {
        return jdbc.sql("SELECT available FROM stock WHERE product = :product")
                .param("product", product)
                .query(Integer.class)
                .optional()
                .orElse(0);
    }

    /** Sets a product's available stock, creating the product if needed (for experiments). */
    @Transactional
    public void setStock(String product, int available) {
        if (available < 0) {
            throw new IllegalArgumentException("available must be >= 0");
        }
        jdbc.sql("""
                        INSERT INTO stock (product, available) VALUES (:product, :available)
                        ON CONFLICT (product) DO UPDATE SET available = EXCLUDED.available
                        """)
                .param("product", product)
                .param("available", available)
                .update();
    }

    /** Stock levels and active (RESERVED) reservations. */
    public Snapshot snapshot() {
        Map<String, Integer> stock = jdbc.sql("SELECT product, available FROM stock ORDER BY product")
                .query((rs, row) -> Map.entry(rs.getString(1), rs.getInt(2)))
                .list().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (a, b) -> a,
                        java.util.LinkedHashMap::new));
        List<Reservation> reservations = jdbc.sql("""
                        SELECT order_id, product, quantity, status, reserved_at, released_at
                        FROM reservations WHERE status = 'RESERVED' ORDER BY reserved_at
                        """)
                .query(Reservation.class)
                .list();
        return new Snapshot(stock, reservations);
    }
}
