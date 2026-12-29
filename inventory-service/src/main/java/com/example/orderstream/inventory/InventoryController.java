package com.example.orderstream.inventory;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/inventory")
public class InventoryController {

    public record StockUpdate(int available) {
    }

    private final InventoryService inventoryService;

    public InventoryController(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    /** Current stock levels and active reservations. */
    @GetMapping
    public InventoryService.Snapshot getInventory() {
        return inventoryService.snapshot();
    }

    /** Reservations, newest first; {@code ?status=RELEASED} lists compensated orders. */
    @GetMapping("/reservations")
    public List<InventoryService.Reservation> getReservations(@RequestParam(required = false) String status) {
        return inventoryService.reservations(status);
    }

    @GetMapping("/reservations/{orderId}")
    public ResponseEntity<InventoryService.Reservation> getReservation(@PathVariable String orderId) {
        return ResponseEntity.of(inventoryService.reservation(orderId));
    }

    /** Sets a product's available stock, e.g. {@code {"available": 5}}. */
    @PutMapping("/{product}")
    public InventoryService.Snapshot setStock(@PathVariable String product, @RequestBody StockUpdate update) {
        inventoryService.setStock(product, update.available());
        return inventoryService.snapshot();
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<String> badRequest(IllegalArgumentException ex) {
        return ResponseEntity.badRequest().body(ex.getMessage());
    }
}
