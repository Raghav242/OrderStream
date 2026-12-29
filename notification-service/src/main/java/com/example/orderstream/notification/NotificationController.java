package com.example.orderstream.notification;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
public class NotificationController {

    private final NotificationEventListener notifications;

    public NotificationController(NotificationEventListener notifications) {
        this.notifications = notifications;
    }

    /** Notifications sent by this instance. */
    @GetMapping("/notifications")
    public List<NotificationEventListener.Notification> getNotifications() {
        return notifications.sent();
    }
}
