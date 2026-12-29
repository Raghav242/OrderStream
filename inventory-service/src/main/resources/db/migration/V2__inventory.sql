CREATE TABLE stock (
    product   VARCHAR(100) PRIMARY KEY,
    available INT          NOT NULL CHECK (available >= 0)
);

-- One reservation per order; RELEASED rows are kept as history.
CREATE TABLE reservations (
    order_id    VARCHAR(100) PRIMARY KEY,
    product     VARCHAR(100) NOT NULL REFERENCES stock (product),
    quantity    INT          NOT NULL CHECK (quantity > 0),
    status      VARCHAR(20)  NOT NULL CHECK (status IN ('RESERVED', 'RELEASED')),
    reserved_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
    released_at TIMESTAMPTZ
);

INSERT INTO stock (product, available) VALUES ('Laptop', 10), ('Phone', 25), ('Headphones', 50);
