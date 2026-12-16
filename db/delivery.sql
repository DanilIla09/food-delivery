CREATE TABLE IF NOT EXISTS couriers (
    id   int  PRIMARY KEY,
    name text NOT NULL,
    busy boolean NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS couriers_free ON couriers (id) WHERE NOT busy;

CREATE TABLE IF NOT EXISTS deliveries (
    order_id    uuid        PRIMARY KEY,
    customer_id text        NOT NULL,
    address     text        NOT NULL,
    courier_id  int         REFERENCES couriers (id),
    status      text        NOT NULL DEFAULT 'WAITING'
        CHECK (status IN ('WAITING','ASSIGNED','DELIVERED')),
    created_at  timestamptz NOT NULL DEFAULT now(),
    arrives_at  timestamptz
);
-- The database itself guarantees: a courier carries at most one active order.
CREATE UNIQUE INDEX IF NOT EXISTS one_active_delivery_per_courier
    ON deliveries (courier_id) WHERE status = 'ASSIGNED';
CREATE INDEX IF NOT EXISTS deliveries_waiting ON deliveries (created_at) WHERE status = 'WAITING';
