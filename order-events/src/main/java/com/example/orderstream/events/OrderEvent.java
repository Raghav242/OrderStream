package com.example.orderstream.events;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

import java.time.Instant;

/**
 * Base type of every event in the order saga.
 *
 * <p>Each event is serialized as JSON with an {@code eventType} property
 * (for example {@code "eventType":"OrderCreated"}). Consumers deserialize into
 * {@code OrderEvent} and Jackson picks the concrete record from that property,
 * so one listener can receive several event types and no Java class names
 * travel in message headers.
 *
 * <p>All events are keyed by {@link #orderId()}, which keeps every event of one
 * order on the same partition of each topic.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "eventType")
@JsonSubTypes({
        @JsonSubTypes.Type(value = OrderCreatedEvent.class, name = "OrderCreated"),
        @JsonSubTypes.Type(value = InventoryReservedEvent.class, name = "InventoryReserved"),
        @JsonSubTypes.Type(value = InventoryRejectedEvent.class, name = "InventoryRejected"),
        @JsonSubTypes.Type(value = PaymentCompletedEvent.class, name = "PaymentCompleted"),
        @JsonSubTypes.Type(value = PaymentFailedEvent.class, name = "PaymentFailed"),
        @JsonSubTypes.Type(value = InventoryReleasedEvent.class, name = "InventoryReleased"),
        @JsonSubTypes.Type(value = OrderConfirmedEvent.class, name = "OrderConfirmed"),
        @JsonSubTypes.Type(value = OrderCancelledEvent.class, name = "OrderCancelled")
})
public sealed interface OrderEvent permits
        OrderCreatedEvent, InventoryReservedEvent, InventoryRejectedEvent,
        PaymentCompletedEvent, PaymentFailedEvent, InventoryReleasedEvent,
        OrderConfirmedEvent, OrderCancelledEvent {

    String eventId();

    String orderId();

    Instant occurredAt();
}
