package com.example.orderstream.payment;

import com.example.orderstream.events.InventoryReservedEvent;
import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.PaymentCompletedEvent;
import com.example.orderstream.events.PaymentFailedEvent;
import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.DeadLetterTopics;
import com.example.orderstream.kafka.FailureSimulator;
import com.example.orderstream.kafka.PermanentEventException;
import com.example.orderstream.kafka.TransientEventException;
import com.example.orderstream.kafka.test.OrderStreamIntegrationTest;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static com.example.orderstream.kafka.KafkaTestSupport.assertDeadLettered;
import static com.example.orderstream.kafka.KafkaTestSupport.assertNoRecord;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitCommittedPast;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitRecord;
import static com.example.orderstream.kafka.KafkaTestSupport.countRecords;
import static com.example.orderstream.kafka.KafkaTestSupport.sendRaw;
import static org.assertj.core.api.Assertions.assertThat;

@OrderStreamIntegrationTest
class PaymentServiceIntegrationTest {

    private static final String GROUP = "payment-group";
    private static final String SOURCE = Topics.INVENTORY_RESERVED;
    private static final String DLT = DeadLetterTopics.of(SOURCE);

    private final JsonMapper json = JsonMapper.builder().build();

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Autowired
    private PaymentService paymentService;

    @Autowired
    private FailureSimulator failureSimulator;

    @Test
    void transientFailureIsRetriedThenSucceeds() throws Exception {
        InventoryReservedEvent event = reserved("FAIL-PAYMENT-TRANSIENT-2-" + suffix(), "100.00");
        send(event, 0);

        ConsumerRecord<String, byte[]> completed = awaitRecord(broker, Topics.PAYMENTS_COMPLETED, event.orderId());

        assertThat(json.readValue(completed.value(), OrderEvent.class)).isInstanceOf(PaymentCompletedEvent.class);
        assertThat(failureSimulator.attempts(event.eventId())).isEqualTo(3);
        assertNoRecord(broker, DLT, event.orderId(), Duration.ofSeconds(2));
    }

    @Test
    void duplicatesAndRedeliveriesChargeOnce() throws Exception {
        InventoryReservedEvent event = reserved("ORD-" + suffix(), "250.00");
        send(event, 0);
        send(event, 0);
        // The same order again under a new eventId (e.g. an upstream re-publish).
        send(new InventoryReservedEvent(UUID.randomUUID().toString(), event.orderId(), "Laptop", 1,
                event.amount(), Instant.now()), 0);

        awaitRecord(broker, Topics.PAYMENTS_COMPLETED, event.orderId());
        assertThat(countRecords(broker, Topics.PAYMENTS_COMPLETED, event.orderId(), Duration.ofSeconds(3)))
                .isEqualTo(1);
        assertThat(paymentService.find(event.orderId())).hasValueSatisfying(payment ->
                assertThat(payment.status()).isEqualTo(Payment.Status.COMPLETED));
    }

    @Test
    void exhaustedRetriesGoToTheDltWithPayloadKeyAndMetadata() throws Exception {
        InventoryReservedEvent event = reserved("FAIL-PAYMENT-TRANSIENT-9-" + suffix(), "100.00");
        long offset = send(event, 2);

        ConsumerRecord<String, byte[]> dlt = awaitRecord(broker, DLT, event.orderId());

        assertDeadLettered(dlt, SOURCE, 2, offset, GROUP, TransientEventException.class);
        assertThat(dlt.key()).isEqualTo(event.orderId());
        assertThat(json.readValue(dlt.value(), OrderEvent.class)).isEqualTo(event);
        assertThat(failureSimulator.attempts(event.eventId())).isEqualTo(4); // 1 attempt + 3 retries
        awaitCommittedPast(broker, GROUP, SOURCE, 2, offset);
        assertThat(paymentService.find(event.orderId())).isEmpty();
    }

    @Test
    void permanentFailureSkipsRetries() throws Exception {
        InventoryReservedEvent event = reserved("FAIL-PAYMENT-PERMANENT-" + suffix(), "100.00");
        long offset = send(event, 1);

        assertDeadLettered(awaitRecord(broker, DLT, event.orderId()), SOURCE, 1, offset, GROUP,
                PermanentEventException.class);
        assertThat(failureSimulator.attempts(event.eventId())).isEqualTo(1);
        awaitCommittedPast(broker, GROUP, SOURCE, 1, offset);
    }

    @Test
    void malformedJsonIsDeadLetteredAsTheOriginalBytes() throws Exception {
        String key = "BAD-" + suffix();
        byte[] malformed = "{\"eventType\":\"InventoryReserved\",\"orderId\":".getBytes(StandardCharsets.UTF_8);
        long offset = sendRaw(broker, SOURCE, 1, key, malformed);

        ConsumerRecord<String, byte[]> dlt = awaitRecord(broker, DLT, key);

        assertDeadLettered(dlt, SOURCE, 1, offset, GROUP, DeserializationException.class);
        assertThat(dlt.value()).isEqualTo(malformed);
        awaitCommittedPast(broker, GROUP, SOURCE, 1, offset);
    }

    @Test
    void unexpectedEventTypeIsAPermanentFailure() throws Exception {
        String orderId = "ORD-" + suffix();
        PaymentFailedEvent wrongType = new PaymentFailedEvent(UUID.randomUUID().toString(), orderId,
                BigDecimal.ONE, "not for this topic", Instant.now());
        long offset = kafkaTemplate.send(SOURCE, 0, orderId, wrongType).get().getRecordMetadata().offset();

        assertDeadLettered(awaitRecord(broker, DLT, orderId), SOURCE, 0, offset, GROUP,
                PermanentEventException.class);
    }

    @Test
    void businessRejectionIsASagaEventNotADeadLetter() throws Exception {
        InventoryReservedEvent event = reserved("ORD-" + suffix(), "9000.00");
        send(event, 0);

        ConsumerRecord<String, byte[]> failed = awaitRecord(broker, Topics.PAYMENTS_FAILED, event.orderId());

        assertThat(json.readValue(failed.value(), OrderEvent.class)).isInstanceOf(PaymentFailedEvent.class);
        assertThat(paymentService.find(event.orderId())).hasValueSatisfying(payment ->
                assertThat(payment.status()).isEqualTo(Payment.Status.FAILED));
        assertNoRecord(broker, DLT, event.orderId(), Duration.ofSeconds(2));
    }

    private long send(InventoryReservedEvent event, int partition) throws Exception {
        return kafkaTemplate.send(SOURCE, partition, event.orderId(), event).get().getRecordMetadata().offset();
    }

    private static InventoryReservedEvent reserved(String orderId, String amount) {
        return new InventoryReservedEvent(UUID.randomUUID().toString(), orderId, "Laptop", 1,
                new BigDecimal(amount), Instant.now());
    }

    private static String suffix() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
