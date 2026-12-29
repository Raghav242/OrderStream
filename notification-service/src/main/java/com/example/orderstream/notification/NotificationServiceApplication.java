package com.example.orderstream.notification;

import com.example.orderstream.kafka.FailureSimulator;
import com.example.orderstream.kafka.KafkaErrorHandlingConfig;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@Import({KafkaErrorHandlingConfig.class, FailureSimulator.class})
public class NotificationServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}
