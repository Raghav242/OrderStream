package com.example.orderstream.kafka;

import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Everything a service needs from kafka-support: error handling and DLTs,
 * idempotent consumption, the transactional outbox and its relay, DLT replay,
 * event history and failure simulation. Services enable it with
 * {@code @Import(MessagingConfig.class)}.
 */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ComponentScan(basePackageClasses = MessagingConfig.class)
public class MessagingConfig {
}
