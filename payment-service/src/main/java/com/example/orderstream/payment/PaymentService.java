package com.example.orderstream.payment;

import com.example.orderstream.events.InventoryReservedEvent;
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

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Simulated payment processor with one deterministic rule: amounts above
 * {@code payment.max-amount} are declined. {@code payments.order_id} is unique,
 * so an order is charged at most once however often it is delivered.
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);
    private static final String COLUMNS = "payment_id, order_id, amount, status, reason, created_at";

    private final JdbcClient jdbc;
    private final Outbox outbox;
    private final ProcessedEvents processedEvents;
    private final BigDecimal maxAmount;
    private final String instanceId;

    public PaymentService(JdbcClient jdbc, Outbox outbox, ProcessedEvents processedEvents,
                          @Value("${payment.max-amount}") BigDecimal maxAmount,
                          @Value("${app.instance-id}") String instanceId) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.processedEvents = processedEvents;
        this.maxAmount = maxAmount;
        this.instanceId = instanceId;
    }

    @Transactional
    public void onInventoryReserved(InventoryReservedEvent event, ConsumerRecordMetadata meta) {
        if (!processedEvents.markProcessed(event, meta)) {
            return;
        }
        charge(event.orderId(), event.amount()).ifPresentOrElse(payment -> {
            if (payment.status() == Payment.Status.COMPLETED) {
                log.info("[PAYMENT] instance={} charged {} for order {} ({})",
                        instanceId, payment.amount(), payment.orderId(), payment.paymentId());
                outbox.add(Topics.PAYMENTS_COMPLETED, new PaymentCompletedEvent(UUID.randomUUID().toString(),
                        payment.orderId(), payment.paymentId(), payment.amount(), Instant.now()));
            } else {
                log.info("[PAYMENT] instance={} declined order {}: {}", instanceId, payment.orderId(), payment.reason());
                outbox.add(Topics.PAYMENTS_FAILED, new PaymentFailedEvent(UUID.randomUUID().toString(),
                        payment.orderId(), payment.amount(), payment.reason(), Instant.now()));
            }
        }, () -> log.warn("[PAYMENT] instance={} order {} was already charged; ignoring", instanceId, event.orderId()));
    }

    /**
     * Charges an order once.
     *
     * @return the new payment, or empty if the order already has one
     */
    @Transactional
    public Optional<Payment> charge(String orderId, BigDecimal amount) {
        boolean declined = amount.compareTo(maxAmount) > 0;
        return jdbc.sql("INSERT INTO payments (payment_id, order_id, amount, status, reason)"
                        + " VALUES (:paymentId, :orderId, :amount, :status, :reason)"
                        + " ON CONFLICT (order_id) DO NOTHING RETURNING " + COLUMNS)
                .param("paymentId", "PAY-" + UUID.randomUUID().toString().substring(0, 8))
                .param("orderId", orderId)
                .param("amount", amount)
                .param("status", (declined ? Payment.Status.FAILED : Payment.Status.COMPLETED).name())
                .param("reason", declined ? "Amount " + amount + " exceeds limit " + maxAmount : null)
                .query(Payment.class)
                .optional();
    }

    public Optional<Payment> find(String orderId) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM payments WHERE order_id = :orderId")
                .param("orderId", orderId)
                .query(Payment.class)
                .optional();
    }

    public List<Payment> findAll() {
        return jdbc.sql("SELECT " + COLUMNS + " FROM payments ORDER BY created_at DESC LIMIT 500")
                .query(Payment.class)
                .list();
    }
}
