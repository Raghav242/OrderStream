package com.example.orderstream.inventory;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class InventoryServiceTest {

    private final InventoryService inventory = new InventoryService();

    @Test
    void reservesAvailableStock() {
        assertThat(inventory.reserve("ORD-1", "Laptop", 3)).isEmpty();
        assertThat(inventory.available("Laptop")).isEqualTo(7);
        assertThat(inventory.snapshot().reservations()).containsKey("ORD-1");
    }

    @Test
    void rejectsInsufficientStockWithoutChangingIt() {
        assertThat(inventory.reserve("ORD-1", "Laptop", 11)).hasValueSatisfying(reason ->
                assertThat(reason).startsWith("Insufficient stock"));
        assertThat(inventory.available("Laptop")).isEqualTo(10);
    }

    @Test
    void rejectsUnknownProduct() {
        assertThat(inventory.reserve("ORD-1", "Tablet", 1)).hasValue("Unknown product Tablet");
    }

    @Test
    void releaseRestoresReservedStockOnce() {
        inventory.reserve("ORD-1", "Phone", 5);

        assertThat(inventory.release("ORD-1"))
                .hasValue(new InventoryService.Reservation("Phone", 5));
        assertThat(inventory.available("Phone")).isEqualTo(25);
        assertThat(inventory.release("ORD-1")).isEmpty();
        assertThat(inventory.available("Phone")).isEqualTo(25);
    }
}
