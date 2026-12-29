package com.example.orderstream.order;

import com.example.orderstream.events.Topics;
import com.example.orderstream.kafka.DeadLetterTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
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
 * any order. Topics are replicated ({@code orderstream.kafka.replication-factor},
 * default 3) and need {@code min-insync-replicas} (default 2) acknowledgements
 * for an {@code acks=all} write.
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    public KafkaAdmin.NewTopics orderServiceTopics(
            @Value("${orderstream.kafka.replication-factor:3}") short replicationFactor,
            @Value("${orderstream.kafka.min-insync-replicas:2}") int minInsyncReplicas) {
        List<String> consumed = List.of(Topics.INVENTORY_REJECTED, Topics.PAYMENTS_COMPLETED, Topics.PAYMENTS_FAILED);
        return new KafkaAdmin.NewTopics(Stream.concat(Stream.of(
                        Topics.ORDERS_CREATED, Topics.ORDERS_CONFIRMED, Topics.ORDERS_CANCELLED,
                        Topics.INVENTORY_REJECTED, Topics.PAYMENTS_COMPLETED, Topics.PAYMENTS_FAILED),
                        consumed.stream().map(DeadLetterTopics::of))
                .map(name -> TopicBuilder.name(name)
                        .partitions(Topics.PARTITIONS)
                        .replicas(replicationFactor)
                        .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(minInsyncReplicas))
                        .build())
                .toArray(NewTopic[]::new));
    }
}
