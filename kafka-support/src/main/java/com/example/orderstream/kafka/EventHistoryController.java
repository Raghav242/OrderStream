package com.example.orderstream.kafka;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.OffsetDateTime;
import java.util.List;

/**
 * {@code GET /events[?orderId=&limit=]}: events this service consumed
 * ({@code processed_events}) and published or queued ({@code outbox}), newest
 * first.
 */
@RestController
public class EventHistoryController {

    /** direction is CONSUMED, PUBLISHED or PENDING (still in the outbox). */
    public record EventEntry(String direction, String eventId, String eventType, String orderId, String topic,
                             Integer partition, Long offset, OffsetDateTime at) {
    }

    private final JdbcClient jdbc;

    public EventHistoryController(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @GetMapping("/events")
    public List<EventEntry> events(@RequestParam(required = false) String orderId,
                                   @RequestParam(defaultValue = "100") int limit) {
        return jdbc.sql("""
                        SELECT 'CONSUMED' AS direction, event_id, event_type, order_id, topic,
                               partition_id AS partition, offset_value AS "offset", processed_at AS at
                        FROM processed_events
                        WHERE CAST(:orderId AS VARCHAR) IS NULL OR order_id = :orderId
                        UNION ALL
                        SELECT CASE WHEN published_at IS NULL THEN 'PENDING' ELSE 'PUBLISHED' END,
                               event_id, event_type, order_id, topic,
                               published_partition, published_offset, COALESCE(published_at, created_at)
                        FROM outbox
                        WHERE CAST(:orderId AS VARCHAR) IS NULL OR order_id = :orderId
                        ORDER BY at DESC
                        LIMIT :limit
                        """)
                .param("orderId", orderId)
                .param("limit", Math.min(Math.max(limit, 1), 1000))
                .query(EventEntry.class)
                .list();
    }
}
