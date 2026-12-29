package com.example.orderstream.order;

import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.PaymentCompletedEvent;
import com.example.orderstream.events.PaymentFailedEvent;
import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.DeadLetterReplayService;
import com.example.orderstream.kafka.DeadLetterTopics;
import com.example.orderstream.kafka.EventHistoryController;
import com.example.orderstream.kafka.FailureSimulator;
import com.example.orderstream.kafka.KafkaClusterController;
import com.example.orderstream.kafka.Outbox;
import com.example.orderstream.kafka.OutboxRelay;
import com.example.orderstream.kafka.PermanentEventException;
import com.example.orderstream.kafka.SimulationController;
import com.example.orderstream.kafka.TransientEventException;
import com.example.orderstream.kafka.test.OrderStreamIntegrationTest;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.test.EmbeddedKafkaBroker;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static com.example.orderstream.kafka.KafkaTestSupport.assertDeadLettered;
import static com.example.orderstream.kafka.KafkaTestSupport.assertNoRecord;
import static com.example.orderstream.kafka.KafkaTestSupport.await;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitCommittedPast;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitRecord;
import static com.example.orderstream.kafka.KafkaTestSupport.countRecords;
import static com.example.orderstream.kafka.KafkaTestSupport.sendRaw;
import static org.assertj.core.api.Assertions.assertThat;

@OrderStreamIntegrationTest
class OrderServiceIntegrationTest {

    private static final String GROUP = "order-group";

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Autowired
    private OrderService orderService;

    @Autowired
    private FailureSimulator failureSimulator;

    @Autowired
    private DeadLetterReplayService replayService;

    @Autowired
    private EventHistoryController eventHistory;

    @Autowired
    private OutboxRelay outboxRelay;

    @Autowired
    private SimulationController simulations;

    @Autowired
    private KafkaClusterController clusterController;

    @Test
    void orderCreatedIsPublishedThroughTheOutbox() {
        String orderId = createOrder("ORD-");

        awaitRecord(broker, Topics.ORDERS_CREATED, orderId);
        assertThat(eventHistory.events(orderId, 10))
                .anySatisfy(entry -> {
                    assertThat(entry.direction()).isEqualTo("PUBLISHED");
                    assertThat(entry.eventType()).isEqualTo("OrderCreatedEvent");
                    assertThat(entry.offset()).isNotNull();
                });
    }

    @Test
    void transientFailureIsRetriedAndTheOrderIsConfirmedOnce() throws Exception {
        String orderId = createOrder("FAIL-ORDER-TRANSIENT-2-");
        PaymentCompletedEvent event = paymentCompleted(orderId);
        kafkaTemplate.send(Topics.PAYMENTS_COMPLETED, orderId, event).get();

        awaitRecord(broker, Topics.ORDERS_CONFIRMED, orderId);
        assertThat(status(orderId)).isEqualTo(Order.Status.CONFIRMED);
        assertThat(failureSimulator.attempts(event.eventId())).isEqualTo(3);
        assertThat(eventHistory.events(orderId, 10))
                .anySatisfy(entry -> assertThat(entry.direction()).isEqualTo("CONSUMED"));
    }

    @Test
    void duplicateDeliveryChangesStateAndPublishesOnce() throws Exception {
        String orderId = createOrder("ORD-");
        PaymentCompletedEvent event = paymentCompleted(orderId);
        kafkaTemplate.send(Topics.PAYMENTS_COMPLETED, orderId, event).get();
        kafkaTemplate.send(Topics.PAYMENTS_COMPLETED, orderId, event).get();
        // A different outcome arriving late cannot reopen a finished order.
        kafkaTemplate.send(Topics.PAYMENTS_FAILED, orderId, new PaymentFailedEvent(UUID.randomUUID().toString(),
                orderId, BigDecimal.TEN, "late", Instant.now())).get();

        awaitRecord(broker, Topics.ORDERS_CONFIRMED, orderId);
        assertThat(countRecords(broker, Topics.ORDERS_CONFIRMED, orderId, Duration.ofSeconds(3))).isEqualTo(1);
        assertNoRecord(broker, Topics.ORDERS_CANCELLED, orderId, Duration.ofSeconds(1));
        assertThat(status(orderId)).isEqualTo(Order.Status.CONFIRMED);
    }

    @Test
    void deadLetteredWorkflowRecoversAfterReplay() throws Exception {
        String orderId = createOrder("ORD-");
        failureSimulator.setRule(orderId, new FailureSimulator.Rule(FailureSimulator.Mode.PERMANENT, 0));
        long offset = kafkaTemplate.send(Topics.PAYMENTS_COMPLETED, 2, orderId, paymentCompleted(orderId)).get()
                .getRecordMetadata().offset();

        assertDeadLettered(awaitRecord(broker, DeadLetterTopics.of(Topics.PAYMENTS_COMPLETED), orderId),
                Topics.PAYMENTS_COMPLETED, 2, offset, GROUP, PermanentEventException.class);
        awaitCommittedPast(broker, GROUP, Topics.PAYMENTS_COMPLETED, 2, offset);
        assertThat(status(orderId)).isEqualTo(Order.Status.PENDING);
        assertThat(replayService.list(Topics.PAYMENTS_COMPLETED))
                .anySatisfy(deadLetter -> {
                    assertThat(deadLetter.key()).isEqualTo(orderId);
                    assertThat(deadLetter.replayed()).isFalse();
                });

        // The operator fixes the cause, then replays the dead letter.
        failureSimulator.removeRule(orderId);
        assertThat(replayService.replay(Topics.PAYMENTS_COMPLETED, null, null))
                .filteredOn(result -> orderId.equals(result.key()))
                .singleElement()
                .satisfies(result -> assertThat(result.status()).isEqualTo("REPLAYED"));

        await("order confirmed after replay", () -> status(orderId) == Order.Status.CONFIRMED);
        assertThat(replayService.replay(Topics.PAYMENTS_COMPLETED, null, null))
                .filteredOn(result -> orderId.equals(result.key()))
                .singleElement()
                .satisfies(result -> assertThat(result.status()).isEqualTo("ALREADY_REPLAYED"));
        assertThat(countRecords(broker, Topics.ORDERS_CONFIRMED, orderId, Duration.ofSeconds(2))).isEqualTo(1);
    }

    @Test
    void exhaustedRetriesLeaveTheOrderPending() throws Exception {
        String orderId = createOrder("FAIL-ORDER-TRANSIENT-9-");
        long offset = kafkaTemplate.send(Topics.PAYMENTS_FAILED, 1, orderId, new PaymentFailedEvent(
                UUID.randomUUID().toString(), orderId, BigDecimal.TEN, "Declined", Instant.now())).get()
                .getRecordMetadata().offset();

        assertDeadLettered(awaitRecord(broker, DeadLetterTopics.of(Topics.PAYMENTS_FAILED), orderId),
                Topics.PAYMENTS_FAILED, 1, offset, GROUP, TransientEventException.class);
        assertThat(status(orderId)).isEqualTo(Order.Status.PENDING);
        assertNoRecord(broker, Topics.ORDERS_CANCELLED, orderId, Duration.ofSeconds(1));
    }

    @Test
    void malformedJsonIsDeadLetteredAsTheOriginalBytes() throws Exception {
        String key = "BAD-" + UUID.randomUUID();
        byte[] malformed = "not json at all".getBytes(StandardCharsets.UTF_8);
        long offset = sendRaw(broker, Topics.INVENTORY_REJECTED, 0, key, malformed);

        var dlt = awaitRecord(broker, DeadLetterTopics.of(Topics.INVENTORY_REJECTED), key);

        assertDeadLettered(dlt, Topics.INVENTORY_REJECTED, 0, offset, GROUP, DeserializationException.class);
        assertThat(dlt.value()).isEqualTo(malformed);
    }

    @Test
    void abortedKafkaTransactionIsInvisibleToReadCommittedConsumers() {
        String key = "TX-ABORT-" + UUID.randomUUID();
        outboxRelay.publishAndAbort(new ProducerRecord<>(Topics.ORDERS_CONFIRMED, key,
                Outbox.toJson(paymentCompleted(key)).getBytes(StandardCharsets.UTF_8)));

        assertThat(countRecords(broker, Topics.ORDERS_CONFIRMED, key, Duration.ofSeconds(3), false)).isEqualTo(1);
        assertThat(countRecords(broker, Topics.ORDERS_CONFIRMED, key, Duration.ofSeconds(3), true)).isZero();
    }

    @Test
    void statsCountOrdersByStatus() {
        long pending = orderService.countByStatus().get(Order.Status.PENDING);
        createOrder("ORD-");

        assertThat(orderService.countByStatus())
                .containsOnlyKeys(Order.Status.values())
                .containsEntry(Order.Status.PENDING, pending + 1);
    }

    @Test
    void redeliverySendsThePublishedEventsAgainUnchanged() throws Exception {
        String orderId = createOrder("ORD-");
        await("OrderCreated published", () -> eventHistory.events(orderId, 10).stream()
                .anyMatch(entry -> entry.direction().equals("PUBLISHED")));
        String eventId = eventHistory.events(orderId, 10).get(0).eventId();

        var redelivered = simulations.redeliver(orderId).getBody();

        assertThat(redelivered).singleElement().satisfies(redelivery -> {
            assertThat(redelivery.eventId()).isEqualTo(eventId);
            assertThat(redelivery.topic()).isEqualTo(Topics.ORDERS_CREATED);
        });
        assertThat(countRecords(broker, Topics.ORDERS_CREATED, orderId, Duration.ofSeconds(3))).isEqualTo(2);
        assertThat(simulations.redeliver("UNKNOWN-" + orderId).getStatusCode().value()).isEqualTo(404);
    }

    @Test
    void clusterViewShowsTopicsPartitionsAndConsumerGroups() throws Exception {
        var cluster = clusterController.cluster();

        assertThat(cluster.brokers()).isNotEmpty().allSatisfy(b -> assertThat(b.online()).isTrue());
        assertThat(cluster.topics())
                .filteredOn(topic -> topic.name().equals(Topics.ORDERS_CREATED))
                .singleElement()
                .satisfies(topic -> assertThat(topic.partitions()).hasSize(Topics.PARTITIONS)
                        .allSatisfy(partition -> assertThat(partition.leader()).isNotNull()));
        await("consumer group listed", () -> {
            try {
                return clusterController.cluster().groups().stream()
                        .anyMatch(group -> group.groupId().equals(GROUP) && !group.partitions().isEmpty());
            } catch (Exception ex) {
                return false;
            }
        });
    }

    private String createOrder(String prefix) {
        String orderId = prefix + UUID.randomUUID().toString().substring(0, 8);
        orderService.create(new CreateOrderRequest(orderId, "Laptop", 1, BigDecimal.TEN));
        return orderId;
    }

    private Order.Status status(String orderId) {
        return orderService.find(orderId).orElseThrow().status();
    }

    private static PaymentCompletedEvent paymentCompleted(String orderId) {
        return new PaymentCompletedEvent(UUID.randomUUID().toString(), orderId, "PAY-1", BigDecimal.TEN, Instant.now());
    }
}
