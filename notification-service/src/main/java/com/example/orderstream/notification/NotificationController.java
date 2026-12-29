package com.example.orderstream.notification;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
public class NotificationController {

    private final NotificationService notificationService;

    public NotificationController(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    /** Sent notifications, newest first, optionally for one order. */
    @GetMapping("/notifications")
    public List<NotificationService.Notification> getNotifications(@RequestParam(required = false) String orderId) {
        return notificationService.find(orderId);
    }
}
