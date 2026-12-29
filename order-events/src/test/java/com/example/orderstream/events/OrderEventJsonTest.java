package com.example.orderstream.events;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class OrderEventJsonTest {

    private final JsonMapper mapper = JsonMapper.builder().build();

    @Test
    void everyEventRoundTripsThroughTheBaseType() {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        BigDecimal amount = new BigDecimal("10.50");
        List<OrderEvent> events = List.of(
                new OrderCreatedEvent("e1", "ORD-1", "Laptop", 1, amount, now),
                new InventoryReservedEvent("e2", "ORD-1", "Laptop", 1, amount, now),
                new InventoryRejectedEvent("e3", "ORD-1", "Laptop", 1, "Insufficient stock", now),
                new PaymentCompletedEvent("e4", "ORD-1", "PAY-1", amount, now),
                new PaymentFailedEvent("e5", "ORD-1", amount, "Limit exceeded", now),
                new InventoryReleasedEvent("e6", "ORD-1", "Laptop", 1, now),
                new OrderConfirmedEvent("e7", "ORD-1", "Laptop", 1, amount, now),
                new OrderCancelledEvent("e8", "ORD-1", "Payment failed", now));

        for (OrderEvent event : events) {
            String json = mapper.writeValueAsString(event);
            assertThat(mapper.readValue(json, OrderEvent.class)).isEqualTo(event);
        }
    }

    @Test
    void eventTypeIsWrittenAsAJsonProperty() {
        String json = mapper.writeValueAsString(new OrderCancelledEvent(
                "e1", "ORD-1", "Out of stock", Instant.parse("2026-01-01T00:00:00Z")));

        assertThat(json)
                .contains("\"eventType\":\"OrderCancelled\"")
                .contains("\"occurredAt\":\"2026-01-01T00:00:00Z\"");
    }

    @Test
    void concreteTypeIsChosenFromJson() {
        String json = """
                {"eventType":"PaymentFailed","eventId":"e1","orderId":"ORD-9",
                 "amount":9000,"reason":"Limit exceeded","occurredAt":"2026-01-01T00:00:00Z"}
                """;

        assertThat(mapper.readValue(json, OrderEvent.class))
                .isInstanceOf(PaymentFailedEvent.class)
                .extracting(OrderEvent::orderId).isEqualTo("ORD-9");
    }
}
