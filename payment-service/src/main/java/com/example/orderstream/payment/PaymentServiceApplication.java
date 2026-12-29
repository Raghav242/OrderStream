package com.example.orderstream.payment;

import com.example.orderstream.kafka.FailureSimulator;
import com.example.orderstream.kafka.KafkaErrorHandlingConfig;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@Import({KafkaErrorHandlingConfig.class, FailureSimulator.class})
public class PaymentServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentServiceApplication.class, args);
    }
}
