package com.example.orderstream.order;

import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.PaymentCompletedEvent;
import com.example.orderstream.events.PaymentFailedEvent;
import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.DeadLetterTopics;
import com.example.orderstream.kafka.FailureSimulator;
import com.example.orderstream.kafka.TransientEventException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static com.example.orderstream.kafka.KafkaTestSupport.assertDeadLettered;
import static com.example.orderstream.kafka.KafkaTestSupport.assertNoRecord;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitCommittedPast;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitRecord;
import static com.example.orderstream.kafka.KafkaTestSupport.sendRaw;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "orderstream.kafka.retry.initial-interval=100ms",
        "orderstream.kafka.retry.max-interval=400ms"})
@EmbeddedKafka(partitions = 3)
class OrderErrorHandlingIntegrationTest {

    private static final String GROUP = "order-group";

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Autowired
    private OrderService orderService;

    @Autowired
    private FailureSimulator failureSimulator;

    @Test
    void transientFailureIsRetriedAndTheOrderIsConfirmedOnce() throws Exception {
        String orderId = createOrder("FAIL-ORDER-TRANSIENT-2-");
        PaymentCompletedEvent event = new PaymentCompletedEvent(UUID.randomUUID().toString(), orderId,
                "PAY-1", BigDecimal.TEN, Instant.now());
        kafkaTemplate.send(Topics.PAYMENTS_COMPLETED, orderId, event).get();

        awaitRecord(broker, Topics.ORDERS_CONFIRMED, orderId);
        assertThat(orderService.find(orderId)).hasValueSatisfying(order ->
                assertThat(order.status()).isEqualTo(Order.Status.CONFIRMED));
        assertThat(failureSimulator.attempts(event.eventId())).isEqualTo(3);
    }

    @Test
    void exhaustedRetriesLeaveTheOrderPendingAndDeadLetterTheEvent() throws Exception {
        String orderId = createOrder("FAIL-ORDER-TRANSIENT-9-");
        PaymentFailedEvent event = new PaymentFailedEvent(UUID.randomUUID().toString(), orderId,
                BigDecimal.TEN, "Declined", Instant.now());
        long offset = kafkaTemplate.send(Topics.PAYMENTS_FAILED, 2, orderId, event).get()
                .getRecordMetadata().offset();

        assertDeadLettered(awaitRecord(broker, DeadLetterTopics.of(Topics.PAYMENTS_FAILED), orderId),
                Topics.PAYMENTS_FAILED, 2, offset, GROUP, TransientEventException.class);
        awaitCommittedPast(broker, GROUP, Topics.PAYMENTS_FAILED, 2, offset);
        assertThat(orderService.find(orderId)).hasValueSatisfying(order ->
                assertThat(order.status()).isEqualTo(Order.Status.PENDING));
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

    private String createOrder(String prefix) {
        String orderId = prefix + UUID.randomUUID().toString().substring(0, 8);
        orderService.create(new CreateOrderRequest(orderId, "Laptop", 1, BigDecimal.TEN)).join();
        return orderId;
    }
}
