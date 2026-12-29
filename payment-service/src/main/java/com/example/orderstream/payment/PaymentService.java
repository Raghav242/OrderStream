package com.example.orderstream.payment;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Collection;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Simulated payment processor with one deterministic rule: amounts above
 * {@code payment.max-amount} are declined.
 */
@Service
public class PaymentService {

    private final Map<String, Payment> payments = new ConcurrentHashMap<>();
    private final BigDecimal maxAmount;

    public PaymentService(@Value("${payment.max-amount}") BigDecimal maxAmount) {
        this.maxAmount = maxAmount;
    }

    /**
     * Charges an order once. A redelivered event (for example after a failed
     * publish) gets the existing result instead of a second charge.
     */
    public Payment charge(String orderId, BigDecimal amount) {
        return payments.computeIfAbsent(orderId, id -> {
            String paymentId = "PAY-" + UUID.randomUUID().toString().substring(0, 8);
            return amount.compareTo(maxAmount) > 0
                    ? new Payment(paymentId, id, amount, Payment.Status.FAILED,
                            "Amount " + amount + " exceeds limit " + maxAmount)
                    : new Payment(paymentId, id, amount, Payment.Status.COMPLETED, null);
        });
    }

    public Collection<Payment> findAll() {
        return payments.values();
    }
}
