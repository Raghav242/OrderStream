package com.example.orderstream.notification;

import com.example.orderstream.events.OrderCancelledEvent;
import com.example.orderstream.events.OrderConfirmedEvent;
import com.example.orderstream.events.OrderEvent;
import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.DeadLetterTopics;
import com.example.orderstream.kafka.TransientEventException;
import com.example.orderstream.kafka.test.OrderStreamIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static com.example.orderstream.kafka.KafkaTestSupport.assertDeadLettered;
import static com.example.orderstream.kafka.KafkaTestSupport.await;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitCommittedPast;
import static com.example.orderstream.kafka.KafkaTestSupport.awaitRecord;
import static org.assertj.core.api.Assertions.assertThat;

@OrderStreamIntegrationTest
class NotificationServiceIntegrationTest {

    private static final String GROUP = "notification-group";

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Autowired
    private NotificationService notifications;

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
        assertThat(notifications.find(orderId)).isEmpty();
    }

    @Test
    void retriedAndDuplicatedEventsNotifyOnce() throws Exception {
        String orderId = "FAIL-NOTIFICATION-TRANSIENT-1-" + suffix();
        OrderCancelledEvent event = new OrderCancelledEvent(UUID.randomUUID().toString(), orderId, "Declined",
                Instant.now());
        kafkaTemplate.send(Topics.ORDERS_CANCELLED, orderId, event).get();
        kafkaTemplate.send(Topics.ORDERS_CANCELLED, orderId, event).get();

        await("notification sent", () -> !notifications.find(orderId).isEmpty());
        Thread.sleep(2000);
        assertThat(notifications.find(orderId)).hasSize(1);
    }

    private static String suffix() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
