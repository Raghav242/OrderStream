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
public class InventoryConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryConsumer.class);

    private final String instanceId;

    public InventoryConsumer(@Value("${app.instance-id}") String instanceId) {
        this.instanceId = instanceId;
    }

    @KafkaListener(
            topics = KafkaTopicConfig.ORDERS_CREATED,
            groupId = "inventory-group",
            clientIdPrefix = "${app.instance-id}-inventory"
    )
    public void updateInventory(ConsumerRecord<String, OrderCreatedEvent> record) {

        OrderCreatedEvent event = record.value();

        log.info("[INVENTORY] instance={} key={} partition={} offset={} - Reserving {} units of {} for order {}",
                instanceId, record.key(), record.partition(), record.offset(),
                event.quantity(), event.product(), event.orderId());
    }
}
