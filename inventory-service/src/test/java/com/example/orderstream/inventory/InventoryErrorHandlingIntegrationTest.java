package com.example.orderstream.inventory;

import com.example.orderstream.events.OrderCreatedEvent;
import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.PaymentFailedEvent;
import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.DeadLetterTopics;
import com.example.orderstream.kafka.FailureSimulator;
import com.example.orderstream.kafka.PermanentEventException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static com.example.orderstream.kafka.KafkaTestSupport.assertDeadLettered;
import static com.example.orderstream.kafka.KafkaTestSupport.assertNoRecord;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitCommittedPast;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitRecord;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "orderstream.kafka.retry.initial-interval=100ms",
        "orderstream.kafka.retry.max-interval=400ms"})
@EmbeddedKafka(partitions = 3)
class InventoryErrorHandlingIntegrationTest {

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
    void compensationSurvivesTransientFailures() throws Exception {
        String orderId = "FAIL-INVENTORY-TRANSIENT-2-" + suffix();
        int before = inventoryService.available("Phone");

        kafkaTemplate.send(Topics.ORDERS_CREATED, orderId, created(orderId, "Phone", 2)).get();
        awaitRecord(broker, Topics.INVENTORY_RESERVED, orderId);
        assertThat(inventoryService.available("Phone")).isEqualTo(before - 2);

        PaymentFailedEvent paymentFailed = new PaymentFailedEvent(UUID.randomUUID().toString(), orderId,
                BigDecimal.TEN, "Declined", Instant.now());
        kafkaTemplate.send(Topics.PAYMENTS_FAILED, orderId, paymentFailed).get();
        awaitRecord(broker, Topics.INVENTORY_RELEASED, orderId);

        assertThat(failureSimulator.attempts(paymentFailed.eventId())).isEqualTo(3);
        assertThat(inventoryService.available("Phone")).isEqualTo(before);
        assertThat(inventoryService.reservation(orderId)).isEmpty();
    }

    @Test
    void permanentFailureIsDeadLetteredNotRejected() throws Exception {
        String orderId = "FAIL-INVENTORY-PERMANENT-" + suffix();
        OrderCreatedEvent event = created(orderId, "Laptop", 1);
        long offset = kafkaTemplate.send(Topics.ORDERS_CREATED, 1, orderId, event).get()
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
    }

    private static OrderCreatedEvent created(String orderId, String product, int quantity) {
        return new OrderCreatedEvent(UUID.randomUUID().toString(), orderId, product, quantity,
                BigDecimal.TEN, Instant.now());
    }

    private static String suffix() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
