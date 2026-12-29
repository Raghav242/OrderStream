CREATE TABLE notifications (
    id       BIGSERIAL    PRIMARY KEY,
    event_id VARCHAR(64)  NOT NULL UNIQUE,
    order_id VARCHAR(100) NOT NULL,
    message  TEXT         NOT NULL,
    sent_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX notifications_order_idx ON notifications (order_id);
