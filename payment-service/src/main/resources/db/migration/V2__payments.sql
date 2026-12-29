-- order_id is unique: an order is charged at most once.
CREATE TABLE payments (
    payment_id VARCHAR(20)    PRIMARY KEY,
    order_id   VARCHAR(100)   NOT NULL UNIQUE,
    amount     NUMERIC(12, 2) NOT NULL,
    status     VARCHAR(20)    NOT NULL CHECK (status IN ('COMPLETED', 'FAILED')),
    reason     TEXT,
    created_at TIMESTAMPTZ    NOT NULL DEFAULT now()
);
