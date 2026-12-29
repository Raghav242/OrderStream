package com.example.orderstream.events;

/**
 * Topic names shared by all services. Every topic has the same partition
 * count and is keyed by orderId.
 */
public final class Topics {

    public static final int PARTITIONS = 3;

    public static final String ORDERS_CREATED = "orders.created";
    public static final String ORDERS_CONFIRMED = "orders.confirmed";
    public static final String ORDERS_CANCELLED = "orders.cancelled";

    public static final String INVENTORY_RESERVED = "inventory.reserved";
    public static final String INVENTORY_REJECTED = "inventory.rejected";
    public static final String INVENTORY_RELEASED = "inventory.released";

    public static final String PAYMENTS_COMPLETED = "payments.completed";
    public static final String PAYMENTS_FAILED = "payments.failed";

    private Topics() {
    }
}
