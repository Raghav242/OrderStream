package com.example.kafka_orders.OrderConsumer;

import com.example.kafka_orders.config.KafkaTopicConfig;
import com.example.kafka_orders.event.OrderCreatedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class NotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    private final String instanceId;

    public NotificationConsumer(@Value("${app.instance-id}") String instanceId) {
        this.instanceId = instanceId;
    }

    @KafkaListener(
            topics = KafkaTopicConfig.ORDERS_CREATED,
            groupId = "notification-group",
            clientIdPrefix = "${app.instance-id}-notification"
    )
    public void sendNotification(ConsumerRecord<String, OrderCreatedEvent> record) {

        OrderCreatedEvent event = record.value();

        log.info("[NOTIFICATION] instance={} key={} partition={} offset={} - Order received: {}",
                instanceId, record.key(), record.partition(), record.offset(),
                event.orderId());
    }
}
