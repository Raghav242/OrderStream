-- Messaging tables used by kafka-support. Every service applies this migration
-- in its own schema; service-specific migrations start at V2.

-- Transactional outbox: events are inserted in the same transaction as the
-- business change and published to Kafka by OutboxRelay.
CREATE TABLE outbox (
    id                  BIGSERIAL    PRIMARY KEY,
    event_id            VARCHAR(64)  NOT NULL UNIQUE,
    order_id            VARCHAR(100) NOT NULL,
    event_type          VARCHAR(64)  NOT NULL,
    topic               VARCHAR(255) NOT NULL,
    payload             TEXT         NOT NULL,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at        TIMESTAMPTZ,
    published_partition INT,
    published_offset    BIGINT
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX outbox_order_idx ON outbox (order_id);

-- Idempotent consumer: one row per consumed event, written in the same
-- transaction as its business effect. A redelivered event is skipped.
CREATE TABLE processed_events (
    event_id     VARCHAR(64)  PRIMARY KEY,
    order_id     VARCHAR(100) NOT NULL,
    event_type   VARCHAR(64)  NOT NULL,
    topic        VARCHAR(255) NOT NULL,
    partition_id INT          NOT NULL,
    offset_value BIGINT       NOT NULL,
    processed_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX processed_events_order_idx ON processed_events (order_id);

-- DLT records this service has replayed, so each is replayed at most once.
CREATE TABLE dlt_replays (
    dlt_topic     VARCHAR(255) NOT NULL,
    dlt_partition INT          NOT NULL,
    dlt_offset    BIGINT       NOT NULL,
    record_key    VARCHAR(255),
    replayed_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (dlt_topic, dlt_partition, dlt_offset)
);
