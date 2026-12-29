package com.example.kafka_orders.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    public static final String ORDERS_CREATED = "orders.created";

    /**
     * KafkaAdmin creates this topic on startup, or increases the partition
     * count of an existing topic that has fewer partitions. Partitions are
     * never decreased.
     */
    @Bean
    public NewTopic ordersCreatedTopic() {
        return TopicBuilder.name(ORDERS_CREATED)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
