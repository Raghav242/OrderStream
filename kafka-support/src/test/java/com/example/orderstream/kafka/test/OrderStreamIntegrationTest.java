package com.example.orderstream.kafka.test;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * A service integration test against an embedded single-broker Kafka (so
 * replication factor and min ISR are 1) and a PostgreSQL container, with short
 * retry backoff and outbox polling.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "orderstream.kafka.replication-factor=1",
        "orderstream.kafka.min-insync-replicas=1",
        "orderstream.kafka.retry.initial-interval=100ms",
        "orderstream.kafka.retry.max-interval=400ms",
        "orderstream.outbox.poll-interval=50ms"})
@EmbeddedKafka(partitions = 3, brokerProperties = {
        "transaction.state.log.replication.factor=1",
        "transaction.state.log.min.isr=1"})
@Import(PostgresTestConfiguration.class)
public @interface OrderStreamIntegrationTest {
}
