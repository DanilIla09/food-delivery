-- Order service. Applied to both shards; a customer lives on exactly one shard.
CREATE TABLE IF NOT EXISTS orders (
    id               uuid PRIMARY KEY,           -- last byte = virtual bucket
    bucket           smallint    NOT NULL,       -- crc32(customer_id) % 64, routes to a shard
    customer_id      text        NOT NULL,
    restaurant_id    text        NOT NULL,
    restaurant_name  text        NOT NULL,
    status           text        NOT NULL CHECK (status IN
        ('CREATED','PAID','COOKING','READY','DELIVERING','DELIVERED','CANCELLING','CANCELLED')),
    total            bigint      NOT NULL CHECK (total > 0),   -- whole tenge, never float
    address          text        NOT NULL,
    comment          text        NOT NULL DEFAULT '',
    cancel_requested boolean     NOT NULL DEFAULT false,
    cancel_reason    text,
    idempotency_key  text        NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    -- A retried POST cannot create a second order. Enforceable locally, because
    -- all orders of one customer are on the same shard.
    UNIQUE (customer_id, idempotency_key)
);
-- "My orders, newest first": equality column, then the sort column.
CREATE INDEX IF NOT EXISTS orders_by_customer   ON orders (customer_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS orders_by_restaurant ON orders (restaurant_id, created_at DESC);

CREATE TABLE IF NOT EXISTS order_items (
    order_id uuid   NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    dish_id  text   NOT NULL,
    name     text   NOT NULL,                    -- snapshot: later menu edits do not
    price    bigint NOT NULL CHECK (price > 0),  -- rewrite what the customer agreed to
    qty      int    NOT NULL CHECK (qty > 0),
    PRIMARY KEY (order_id, dish_id)
);

CREATE TABLE IF NOT EXISTS order_history (
    event_id   uuid PRIMARY KEY,
    order_id   uuid        NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    event_type text        NOT NULL,
    status     text        NOT NULL,             -- status after this event
    at         timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS order_history_by_order ON order_history (order_id, at);
