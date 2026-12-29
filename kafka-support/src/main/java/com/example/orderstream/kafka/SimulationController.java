package com.example.orderstream.kafka;

import com.example.orderstream.events.OrderCreatedEvent;
import com.example.orderstream.events.Topics;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Failure simulation on this service instance:
 * <ul>
 *   <li>{@code GET /simulations/failures}: active rules</li>
 *   <li>{@code PUT /simulations/failures/{orderId}} with
 *       {@code {"mode":"TRANSIENT","failures":2}} or {@code {"mode":"PERMANENT"}}</li>
 *   <li>{@code DELETE /simulations/failures/{orderId}}</li>
 *   <li>{@code POST /simulations/aborted-transaction} with {@code {"orderId":"..."}}:
 *       writes an OrderCreated event to {@code orders.created} in a Kafka
 *       transaction and aborts it</li>
 *   <li>{@code POST /simulations/redeliver/{orderId}}: sends this service's
 *       published events for the order to Kafka again, unchanged (a duplicate
 *       delivery that consumers skip by eventId)</li>
 * </ul>
 */
@RestController
@RequestMapping("/simulations")
public class SimulationController {

    public record AbortedTransactionRequest(String orderId) {
    }

    public record AbortedTransaction(String topic, String key, int partition, long offset, boolean committed) {
    }

    public record Redelivery(String eventId, String eventType, String topic, String key, int partition,
                             long offset) {
    }

    private record PublishedEvent(String eventId, String eventType, String topic, String payload) {
    }

    private static final Logger log = LoggerFactory.getLogger(SimulationController.class);

    private final FailureSimulator failureSimulator;
    private final OutboxRelay publisher;
    private final JdbcClient jdbc;

    public SimulationController(FailureSimulator failureSimulator, OutboxRelay publisher, JdbcClient jdbc) {
        this.failureSimulator = failureSimulator;
        this.publisher = publisher;
        this.jdbc = jdbc;
    }

    @GetMapping("/failures")
    public Map<String, Object> failures() {
        return Map.of("service", failureSimulator.service(), "rules", failureSimulator.rules(),
                "attempts", failureSimulator.attemptsByOrder());
    }

    @PutMapping("/failures/{orderId}")
    public ResponseEntity<FailureSimulator.Rule> setFailure(@PathVariable String orderId,
                                                            @RequestBody FailureSimulator.Rule rule) {
        if (rule.mode() == null || (rule.mode() == FailureSimulator.Mode.TRANSIENT && rule.failures() < 1)) {
            return ResponseEntity.badRequest().build();
        }
        failureSimulator.setRule(orderId, rule);
        return ResponseEntity.ok(rule);
    }

    @DeleteMapping("/failures/{orderId}")
    public ResponseEntity<Void> clearFailure(@PathVariable String orderId) {
        return failureSimulator.removeRule(orderId)
                ? ResponseEntity.noContent().build()
                : ResponseEntity.notFound().build();
    }

    @PostMapping("/aborted-transaction")
    public AbortedTransaction abortedTransaction(@RequestBody AbortedTransactionRequest request) {
        String orderId = request.orderId() != null ? request.orderId() : "TX-ABORT-" + UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(UUID.randomUUID().toString(), orderId,
                "Laptop", 1, BigDecimal.ONE, Instant.now());
        RecordMetadata metadata = publisher.publishAndAbort(new ProducerRecord<>(Topics.ORDERS_CREATED, orderId,
                Outbox.toJson(event).getBytes(StandardCharsets.UTF_8)));
        return new AbortedTransaction(Topics.ORDERS_CREATED, orderId, metadata.partition(), metadata.offset(), false);
    }

    @PostMapping("/redeliver/{orderId}")
    public ResponseEntity<List<Redelivery>> redeliver(@PathVariable String orderId) {
        List<PublishedEvent> events = jdbc.sql("""
                        SELECT event_id, event_type, topic, payload FROM outbox
                        WHERE order_id = :orderId AND published_at IS NOT NULL ORDER BY id
                        """)
                .param("orderId", orderId)
                .query(PublishedEvent.class)
                .list();
        if (events.isEmpty()) {
            return ResponseEntity.notFound().build();
        }
        List<RecordMetadata> sent = publisher.publishInTransaction(events.stream()
                .map(event -> new ProducerRecord<>(event.topic(), orderId,
                        event.payload().getBytes(StandardCharsets.UTF_8)))
                .toList());
        List<Redelivery> result = new ArrayList<>();
        for (int i = 0; i < events.size(); i++) {
            PublishedEvent event = events.get(i);
            result.add(new Redelivery(event.eventId(), event.eventType(), event.topic(), orderId,
                    sent.get(i).partition(), sent.get(i).offset()));
        }
        log.info("[SIMULATED] redelivered {} event(s) for order {}", result.size(), orderId);
        return ResponseEntity.ok(result);
    }
}
