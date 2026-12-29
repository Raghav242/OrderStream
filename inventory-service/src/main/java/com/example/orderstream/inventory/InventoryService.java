package com.example.orderstream.inventory;

import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Simulated, in-memory stock. Reservations are kept per order so a failed
 * payment can be compensated by releasing exactly what was reserved.
 */
@Service
public class InventoryService {

    public record Reservation(String product, int quantity) {
    }

    public record Snapshot(Map<String, Integer> stock, Map<String, Reservation> reservations) {
    }

    private final Map<String, Integer> stock = new HashMap<>(Map.of(
            "Laptop", 10,
            "Phone", 25,
            "Headphones", 50));
    private final Map<String, Reservation> reservations = new HashMap<>();

    /**
     * Reserves stock for an order.
     *
     * @return empty if the stock was reserved, otherwise the rejection reason
     */
    public synchronized Optional<String> reserve(String orderId, String product, int quantity) {
        if (reservations.containsKey(orderId)) {
            return Optional.empty();
        }
        Integer available = stock.get(product);
        if (available == null) {
            return Optional.of("Unknown product " + product);
        }
        if (quantity <= 0) {
            return Optional.of("Invalid quantity " + quantity);
        }
        if (quantity > available) {
            return Optional.of("Insufficient stock for " + product
                    + ": requested " + quantity + ", available " + available);
        }
        stock.put(product, available - quantity);
        reservations.put(orderId, new Reservation(product, quantity));
        return Optional.empty();
    }

    public synchronized Optional<Reservation> reservation(String orderId) {
        return Optional.ofNullable(reservations.get(orderId));
    }

    /** Returns the order's reserved stock, if any, and removes the reservation. */
    public synchronized Optional<Reservation> release(String orderId) {
        Reservation reservation = reservations.remove(orderId);
        if (reservation != null) {
            stock.merge(reservation.product(), reservation.quantity(), Integer::sum);
        }
        return Optional.ofNullable(reservation);
    }

    public synchronized int available(String product) {
        return stock.getOrDefault(product, 0);
    }

    public synchronized Snapshot snapshot() {
        return new Snapshot(Map.copyOf(stock), Map.copyOf(reservations));
    }
}
