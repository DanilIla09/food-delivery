CREATE TABLE IF NOT EXISTS stock (
    dish_id       text PRIMARY KEY,
    restaurant_id text NOT NULL,
    name          text NOT NULL,
    available     int  NOT NULL CHECK (available >= 0)
);

-- A ticket joins two streams: OrderCreated (items) and PaymentCompleted (paid).
-- They come from different topics, so either may arrive first.
CREATE TABLE IF NOT EXISTS tickets (
    order_id         uuid        PRIMARY KEY,
    customer_id      text        NOT NULL,
    restaurant_id    text,
    address          text,
    items            jsonb,                       -- [{dish_id, name, qty, price}]
    paid             boolean     NOT NULL DEFAULT false,
    cancel_requested boolean     NOT NULL DEFAULT false,
    status           text        NOT NULL DEFAULT 'WAITING'
        CHECK (status IN ('WAITING','COOKING','READY','REJECTED','CANCELLED')),
    ready_at         timestamptz,
    updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS tickets_cooking ON tickets (ready_at) WHERE status = 'COOKING';
