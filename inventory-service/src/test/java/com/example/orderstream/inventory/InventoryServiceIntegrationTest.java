package com.example.orderstream.inventory;

import com.example.orderstream.events.OrderCreatedEvent;
import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.PaymentFailedEvent;
import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.DeadLetterTopics;
import com.example.orderstream.kafka.FailureSimulator;
import com.example.orderstream.kafka.PermanentEventException;
import com.example.orderstream.kafka.test.OrderStreamIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import static com.example.orderstream.kafka.KafkaTestSupport.assertDeadLettered;
import static com.example.orderstream.kafka.KafkaTestSupport.assertNoRecord;
import static com.example.orderstream.kafka.KafkaTestSupport.await;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitCommittedPast;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitRecord;
import static com.example.orderstream.kafka.KafkaTestSupport.countRecords;
import static org.assertj.core.api.Assertions.assertThat;

@OrderStreamIntegrationTest
class InventoryServiceIntegrationTest {

    private static final String GROUP = "inventory-group";

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private FailureSimulator failureSimulator;

    @Test
    void compensationReleasesStockOnceDespiteRetriesAndDuplicates() throws Exception {
        String orderId = "FAIL-INVENTORY-TRANSIENT-2-" + suffix();
        int before = inventoryService.available("Phone");

        kafkaTemplate.send(Topics.ORDERS_CREATED, orderId, created(orderId, "Phone", 2)).get();
        awaitRecord(broker, Topics.INVENTORY_RESERVED, orderId);
        assertThat(inventoryService.available("Phone")).isEqualTo(before - 2);

        PaymentFailedEvent paymentFailed = new PaymentFailedEvent(UUID.randomUUID().toString(), orderId,
                BigDecimal.TEN, "Declined", Instant.now());
        kafkaTemplate.send(Topics.PAYMENTS_FAILED, orderId, paymentFailed).get();
        kafkaTemplate.send(Topics.PAYMENTS_FAILED, orderId, paymentFailed).get();
        awaitRecord(broker, Topics.INVENTORY_RELEASED, orderId);

        // 2 simulated failures + 1 success, then the duplicate delivery (skipped by eventId).
        await("duplicate delivered", () -> failureSimulator.attempts(paymentFailed.eventId()) == 4);
        assertThat(countRecords(broker, Topics.INVENTORY_RELEASED, orderId, Duration.ofSeconds(3))).isEqualTo(1);
        assertThat(inventoryService.available("Phone")).isEqualTo(before);
        assertThat(inventoryService.reservation(orderId)).hasValueSatisfying(reservation ->
                assertThat(reservation.status()).isEqualTo("RELEASED"));
        assertThat(inventoryService.reservations("RELEASED"))
                .anySatisfy(reservation -> assertThat(reservation.orderId()).isEqualTo(orderId));
        assertThat(inventoryService.reservations("RESERVED"))
                .noneSatisfy(reservation -> assertThat(reservation.orderId()).isEqualTo(orderId));
    }

    @Test
    void duplicateOrderCreatedReservesOnce() throws Exception {
        String orderId = "ORD-" + suffix();
        int before = inventoryService.available("Headphones");
        OrderCreatedEvent event = created(orderId, "Headphones", 3);
        kafkaTemplate.send(Topics.ORDERS_CREATED, orderId, event).get();
        kafkaTemplate.send(Topics.ORDERS_CREATED, orderId, event).get();

        awaitRecord(broker, Topics.INVENTORY_RESERVED, orderId);
        assertThat(countRecords(broker, Topics.INVENTORY_RESERVED, orderId, Duration.ofSeconds(3))).isEqualTo(1);
        assertThat(inventoryService.available("Headphones")).isEqualTo(before - 3);
    }

    @Test
    void concurrentReservationsNeverOversell() throws Exception {
        String product = "Widget-" + suffix();
        inventoryService.setStock(product, 5);

        ExecutorService pool = Executors.newFixedThreadPool(10);
        try {
            List<Callable<Boolean>> attempts = IntStream.range(0, 20)
                    .<Callable<Boolean>>mapToObj(i -> () ->
                            inventoryService.reserve("ORD-" + product + "-" + i, product, 1).isEmpty())
                    .toList();
            long reserved = 0;
            for (Future<Boolean> result : pool.invokeAll(attempts)) {
                reserved += result.get() ? 1 : 0;
            }
            assertThat(reserved).isEqualTo(5);
            assertThat(inventoryService.available(product)).isZero();
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void permanentFailureIsDeadLetteredNotRejected() throws Exception {
        String orderId = "FAIL-INVENTORY-PERMANENT-" + suffix();
        long offset = kafkaTemplate.send(Topics.ORDERS_CREATED, 1, orderId, created(orderId, "Laptop", 1)).get()
                .getRecordMetadata().offset();

        assertDeadLettered(awaitRecord(broker, DeadLetterTopics.of(Topics.ORDERS_CREATED), orderId),
                Topics.ORDERS_CREATED, 1, offset, GROUP, PermanentEventException.class);
        awaitCommittedPast(broker, GROUP, Topics.ORDERS_CREATED, 1, offset);
        assertThat(inventoryService.reservation(orderId)).isEmpty();
        assertNoRecord(broker, Topics.INVENTORY_REJECTED, orderId, Duration.ofSeconds(1));
    }

    @Test
    void businessRejectionIsASagaEventNotADeadLetter() throws Exception {
        String orderId = "ORD-" + suffix();
        kafkaTemplate.send(Topics.ORDERS_CREATED, orderId, created(orderId, "Laptop", 500)).get();

        awaitRecord(broker, Topics.INVENTORY_REJECTED, orderId);
        assertNoRecord(broker, DeadLetterTopics.of(Topics.ORDERS_CREATED), orderId, Duration.ofSeconds(2));
        await("no reservation", () -> inventoryService.reservation(orderId).isEmpty());
    }

    private static OrderCreatedEvent created(String orderId, String product, int quantity) {
        return new OrderCreatedEvent(UUID.randomUUID().toString(), orderId, product, quantity,
                BigDecimal.TEN, Instant.now());
    }

    private static String suffix() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
