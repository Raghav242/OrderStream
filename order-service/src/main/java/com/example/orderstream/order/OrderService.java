package com.example.orderstream.order;

import com.example.orderstream.events.OrderCancelledEvent;
import com.example.orderstream.events.OrderConfirmedEvent;
import com.example.orderstream.events.OrderCreatedEvent;
import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.Topics;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Owns order state (in memory) and publishes the order events of the saga.
 * An order starts PENDING and moves once to CONFIRMED or CANCELLED.
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final Map<String, Order> orders = new ConcurrentHashMap<>();
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final String instanceId;

    public OrderService(KafkaTemplate<String, OrderEvent> kafkaTemplate,
                        @Value("${app.instance-id}") String instanceId) {
        this.kafkaTemplate = kafkaTemplate;
        this.instanceId = instanceId;
    }

    /**
     * Stores a PENDING order and publishes OrderCreated. The order is removed
     * again if the event cannot be published.
     *
     * @throws IllegalArgumentException if orderId is missing
     * @throws IllegalStateException    if the orderId is already used
     */
    public CompletableFuture<Order> create(CreateOrderRequest request) {
        if (request.orderId() == null || request.orderId().isBlank()) {
            throw new IllegalArgumentException("orderId is required");
        }
        Order order = new Order(request.orderId(), request.product(), request.quantity(),
                request.amount(), Order.Status.PENDING, null);
        if (orders.putIfAbsent(order.orderId(), order) != null) {
            throw new IllegalStateException("Order " + order.orderId() + " already exists");
        }

        OrderCreatedEvent event = new OrderCreatedEvent(UUID.randomUUID().toString(),
                order.orderId(), order.product(), order.quantity(), order.amount(), Instant.now());

        return publish(Topics.ORDERS_CREATED, event)
                .thenApply(result -> order)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        orders.remove(order.orderId());
                    }
                });
    }

    public void confirm(String orderId) {
        pending(orderId, Order.Status.CONFIRMED).ifPresent(order -> {
            publish(Topics.ORDERS_CONFIRMED, new OrderConfirmedEvent(UUID.randomUUID().toString(),
                    orderId, order.product(), order.quantity(), order.amount(), Instant.now())).join();
            transition(order, Order.Status.CONFIRMED, null);
        });
    }

    public void cancel(String orderId, String reason) {
        pending(orderId, Order.Status.CANCELLED).ifPresent(order -> {
            publish(Topics.ORDERS_CANCELLED, new OrderCancelledEvent(UUID.randomUUID().toString(),
                    orderId, reason, Instant.now())).join();
            transition(order, Order.Status.CANCELLED, reason);
        });
    }

    public Optional<Order> find(String orderId) {
        return Optional.ofNullable(orders.get(orderId));
    }

    public Collection<Order> findAll() {
        return orders.values();
    }

    /** Returns the order if it can still move to {@code target}; other transitions are ignored. */
    private Optional<Order> pending(String orderId, Order.Status target) {
        Order current = orders.get(orderId);
        if (current == null) {
            log.warn("[ORDER] instance={} order {} is unknown to this instance; ignoring {}",
                    instanceId, orderId, target);
            return Optional.empty();
        }
        if (current.status() != Order.Status.PENDING) {
            log.warn("[ORDER] instance={} order {} is already {}; ignoring {}",
                    instanceId, orderId, current.status(), target);
            return Optional.empty();
        }
        return Optional.of(current);
    }

    /**
     * Applied only after the outcome event is published: if publishing fails,
     * the order stays PENDING and the retried input event completes it.
     */
    private void transition(Order current, Order.Status status, String reason) {
        if (orders.replace(current.orderId(), current, current.withStatus(status, reason))) {
            log.info("[ORDER] instance={} order {} {} -> {}{}", instanceId, current.orderId(),
                    Order.Status.PENDING, status, reason == null ? "" : " (" + reason + ")");
        }
    }

    private CompletableFuture<SendResult<String, OrderEvent>> publish(String topic, OrderEvent event) {
        return kafkaTemplate.send(topic, event.orderId(), event).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[PUBLISH FAILED] instance={} topic={} type={} key={}",
                        instanceId, topic, event.getClass().getSimpleName(), event.orderId(), ex);
                return;
            }
            RecordMetadata metadata = result.getRecordMetadata();
            log.info("[PUBLISHED] instance={} topic={} type={} key={} partition={} offset={}",
                    instanceId, topic, event.getClass().getSimpleName(), event.orderId(),
                    metadata.partition(), metadata.offset());
        });
    }
}
