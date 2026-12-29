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
public class PaymentConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentConsumer.class);

    private final String instanceId;

    public PaymentConsumer(@Value("${app.instance-id}") String instanceId) {
        this.instanceId = instanceId;
    }

    @KafkaListener(
            topics = KafkaTopicConfig.ORDERS_CREATED,
            groupId = "payment-group",
            clientIdPrefix = "${app.instance-id}-payment"
    )
    public void processPayment(ConsumerRecord<String, OrderCreatedEvent> record) {

        OrderCreatedEvent event = record.value();

        log.info("[PAYMENT] instance={} key={} partition={} offset={} - Processing ${} for order {}",
                instanceId, record.key(), record.partition(), record.offset(),
                event.amount(), event.orderId());
    }
}
