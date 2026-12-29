package com.example.orderstream.payment;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentServiceTest {

    private final PaymentService payments = new PaymentService(new BigDecimal("5000"));

    @Test
    void completesPaymentsUpToTheLimit() {
        assertThat(payments.charge("ORD-1", new BigDecimal("5000.00")).status())
                .isEqualTo(Payment.Status.COMPLETED);
    }

    @Test
    void failsPaymentsAboveTheLimit() {
        Payment payment = payments.charge("ORD-2", new BigDecimal("5000.01"));

        assertThat(payment.status()).isEqualTo(Payment.Status.FAILED);
        assertThat(payment.reason()).contains("exceeds limit");
    }
}
