package com.example.orderstream.kafka;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Error handling shared by every listener in a service (Spring Boot applies
 * the {@link DefaultErrorHandler} bean to the default listener container
 * factory):
 *
 * <ul>
 *   <li><b>Transient failures</b> are retried {@code max-retries} times (default 3)
 *       with exponential backoff (default 1s, 2s, 4s).</li>
 *   <li><b>Permanent failures</b> ({@link PermanentEventException}, and Spring's
 *       defaults such as deserialization and conversion errors) skip retries.</li>
 *   <li>Permanent or exhausted records go to {@code <source-topic>.DLT}, same
 *       partition, same key, with the original headers plus Spring's
 *       {@code kafka_dlt-*} failure headers. Malformed payloads are written as
 *       their original bytes; deserialized events are written as JSON.</li>
 *   <li>The DLT send must be acknowledged before the source offset is
 *       committed. If it fails, the record is redelivered and recovery is tried
 *       again.</li>
 * </ul>
 *
 * Business rejections are not errors: they are published as normal saga events.
 */
@Configuration(proxyBeanMethods = false)
public class KafkaErrorHandlingConfig implements DisposableBean {

    /** Extra DLT header naming the service instance that dead-lettered the record. */
    public static final String DLT_INSTANCE_HEADER = "orderstream_dlt-instance";

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandlingConfig.class);

    private DefaultKafkaProducerFactory<String, Object> deadLetterProducerFactory;

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            DeadLetterPublishingRecoverer deadLetterPublishingRecoverer,
            MeterRegistry meterRegistry,
            @Value("${orderstream.kafka.retry.max-retries:3}") int maxRetries,
            @Value("${orderstream.kafka.retry.initial-interval:1s}") Duration initialInterval,
            @Value("${orderstream.kafka.retry.multiplier:2.0}") double multiplier,
            @Value("${orderstream.kafka.retry.max-interval:10s}") Duration maxInterval) {

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialInterval.toMillis());
        backOff.setMultiplier(multiplier);
        backOff.setMaxInterval(maxInterval.toMillis());

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(deadLetterPublishingRecoverer, backOff);
        errorHandler.addNotRetryableExceptions(PermanentEventException.class);
        errorHandler.setCommitRecovered(true);
        errorHandler.setRetryListeners(new LoggingRetryListener(maxRetries, meterRegistry));
        return errorHandler;
    }

    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            ProducerFactory<?, ?> producerFactory,
            @Value("${app.instance-id}") String instanceId) {

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                deadLetterTemplate(producerFactory),
                (record, ex) -> new TopicPartition(DeadLetterTopics.of(record.topic()), record.partition()));
        recoverer.setFailIfSendResultIsError(true);
        recoverer.addHeadersFunction((record, ex) -> new RecordHeaders().add(
                new RecordHeader(DLT_INSTANCE_HEADER, instanceId.getBytes(StandardCharsets.UTF_8))));
        return recoverer;
    }

    /**
     * A template that writes raw bytes as-is (malformed records) and anything
     * else as JSON. It is deliberately not a bean, so Spring Boot's own
     * KafkaTemplate and ProducerFactory are still auto-configured.
     */
    private KafkaTemplate<String, Object> deadLetterTemplate(ProducerFactory<?, ?> producerFactory) {
        JacksonJsonSerializer<Object> json = new JacksonJsonSerializer<>();
        json.configure(Map.of(JacksonJsonSerializer.ADD_TYPE_INFO_HEADERS, false), false);

        Map<Class<?>, Serializer<?>> delegates = new LinkedHashMap<>();
        delegates.put(byte[].class, new ByteArraySerializer());
        delegates.put(Object.class, json);

        deadLetterProducerFactory = new DefaultKafkaProducerFactory<>(
                new HashMap<>(producerFactory.getConfigurationProperties()),
                new StringSerializer(), new DelegatingByTypeSerializer(delegates, true));
        deadLetterProducerFactory.setConfigureSerializers(false);
        return new KafkaTemplate<>(deadLetterProducerFactory);
    }

    @Override
    public void destroy() {
        if (deadLetterProducerFactory != null) {
            deadLetterProducerFactory.destroy();
        }
    }

    /** Logs and counts each failed delivery, DLT publication and failed DLT publication. */
    static class LoggingRetryListener implements RetryListener {

        private final int maxRetries;
        private final MeterRegistry meterRegistry;

        LoggingRetryListener(int maxRetries, MeterRegistry meterRegistry) {
            this.maxRetries = maxRetries;
            this.meterRegistry = meterRegistry;
        }

        @Override
        public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
            Throwable cause = NestedExceptionUtils.getMostSpecificCause(ex);
            meterRegistry.counter("orderstream.kafka.failed.deliveries", "topic", record.topic()).increment();
            log.warn("[RETRY] attempt {}/{} failed topic={} partition={} offset={} key={}: {}: {}",
                    deliveryAttempt, maxRetries + 1, record.topic(), record.partition(), record.offset(),
                    record.key(), cause.getClass().getSimpleName(), cause.getMessage());
        }

        @Override
        public void recovered(ConsumerRecord<?, ?> record, Exception ex) {
            meterRegistry.counter("orderstream.dlt.published", "topic", record.topic()).increment();
            log.error("[DLT] published topic={} partition={} offset={} key={} to {}-{}; source offset committed",
                    record.topic(), record.partition(), record.offset(), record.key(),
                    DeadLetterTopics.of(record.topic()), record.partition());
        }

        @Override
        public void recoveryFailed(ConsumerRecord<?, ?> record, Exception original, Exception failure) {
            meterRegistry.counter("orderstream.dlt.failed", "topic", record.topic()).increment();
            log.error("[DLT FAILED] could not dead-letter topic={} partition={} offset={} key={}; "
                            + "offset not committed, record will be redelivered: {}",
                    record.topic(), record.partition(), record.offset(), record.key(), failure.getMessage());
        }
    }
}
