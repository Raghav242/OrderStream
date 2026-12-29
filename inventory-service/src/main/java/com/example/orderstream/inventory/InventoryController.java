package com.example.orderstream.inventory;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class InventoryController {

    private final InventoryService inventoryService;

    public InventoryController(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    /** Current stock levels and active reservations by orderId. */
    @GetMapping("/inventory")
    public InventoryService.Snapshot getInventory() {
        return inventoryService.snapshot();
    }
}
