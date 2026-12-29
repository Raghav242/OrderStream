package com.example.orderstream.notification;

import com.example.orderstream.events.OrderCancelledEvent;
import com.example.orderstream.events.OrderConfirmedEvent;
import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.DeadLetterTopics;
import com.example.orderstream.kafka.TransientEventException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static com.example.orderstream.kafka.KafkaTestSupport.assertDeadLettered;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitCommittedPast;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitRecord;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "orderstream.kafka.retry.initial-interval=100ms",
        "orderstream.kafka.retry.max-interval=400ms"})
@EmbeddedKafka(partitions = 3)
class NotificationErrorHandlingIntegrationTest {

    private static final String GROUP = "notification-group";

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Autowired
    private NotificationEventListener notifications;

    @Test
    void exhaustedRetriesAreDeadLetteredWithoutNotifying() throws Exception {
        String orderId = "FAIL-NOTIFICATION-TRANSIENT-9-" + suffix();
        OrderConfirmedEvent event = new OrderConfirmedEvent(UUID.randomUUID().toString(), orderId,
                "Laptop", 1, BigDecimal.TEN, Instant.now());
        long offset = kafkaTemplate.send(Topics.ORDERS_CONFIRMED, 0, orderId, event).get()
                .getRecordMetadata().offset();

        var dlt = awaitRecord(broker, DeadLetterTopics.of(Topics.ORDERS_CONFIRMED), orderId);

        assertDeadLettered(dlt, Topics.ORDERS_CONFIRMED, 0, offset, GROUP, TransientEventException.class);
        assertThat(JsonMapper.builder().build().readValue(dlt.value(), OrderEvent.class)).isEqualTo(event);
        awaitCommittedPast(broker, GROUP, Topics.ORDERS_CONFIRMED, 0, offset);
        assertThat(notifications.sent()).noneMatch(n -> n.orderId().equals(orderId));
    }

    @Test
    void transientFailureIsRetriedAndNotifiesOnce() throws Exception {
        String orderId = "FAIL-NOTIFICATION-TRANSIENT-1-" + suffix();
        kafkaTemplate.send(Topics.ORDERS_CANCELLED, orderId, new OrderCancelledEvent(
                UUID.randomUUID().toString(), orderId, "Declined", Instant.now())).get();

        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (notifications.sent().stream().noneMatch(n -> n.orderId().equals(orderId))
                && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
        assertThat(notifications.sent()).filteredOn(n -> n.orderId().equals(orderId)).hasSize(1);
    }

    private static String suffix() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
