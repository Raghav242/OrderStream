package com.example.orderstream.order;

import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.DeadLetterTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.List;
import java.util.stream.Stream;

/**
 * Creates (or grows to {@link Topics#PARTITIONS} partitions) every topic this
 * service publishes to or consumes from, plus a dead-letter topic with the
 * same partition count for every topic it consumes, so services can start in
 * any order.
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    public KafkaAdmin.NewTopics orderServiceTopics() {
        List<String> consumed = List.of(Topics.INVENTORY_REJECTED, Topics.PAYMENTS_COMPLETED, Topics.PAYMENTS_FAILED);
        return new KafkaAdmin.NewTopics(Stream.concat(Stream.of(
                        Topics.ORDERS_CREATED, Topics.ORDERS_CONFIRMED, Topics.ORDERS_CANCELLED,
                        Topics.INVENTORY_REJECTED, Topics.PAYMENTS_COMPLETED, Topics.PAYMENTS_FAILED),
                        consumed.stream().map(DeadLetterTopics::of))
                .map(name -> TopicBuilder.name(name).partitions(Topics.PARTITIONS).replicas(1).build())
                .toArray(NewTopic[]::new));
    }
}
