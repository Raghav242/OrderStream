CREATE TABLE orders (
    order_id   VARCHAR(100)   PRIMARY KEY,
    product    VARCHAR(100)   NOT NULL,
    quantity   INT            NOT NULL,
    amount     NUMERIC(12, 2) NOT NULL,
    status     VARCHAR(20)    NOT NULL CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED')),
    reason     TEXT,
    created_at TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ    NOT NULL DEFAULT now()
);
CREATE INDEX orders_status_idx ON orders (status);
