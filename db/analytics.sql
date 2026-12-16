-- Derived data: a read model (CQRS) built only from Kafka events.
-- It can be dropped and rebuilt by replaying the topics (./demo.sh replay).
CREATE TABLE IF NOT EXISTS event_log (
    event_id     uuid        PRIMARY KEY,         -- also deduplicates redeliveries
    topic        text        NOT NULL,
    partition    int         NOT NULL,
    "offset"     bigint      NOT NULL,
    schema_id    int         NOT NULL,
    event_type   text        NOT NULL,
    order_id     uuid        NOT NULL,
    payload      jsonb       NOT NULL,
    occurred_at  timestamptz NOT NULL,
    received_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS event_log_recent   ON event_log (received_at DESC);
CREATE INDEX IF NOT EXISTS event_log_by_order ON event_log (order_id, occurred_at);

-- One row per order. Columns are filled independently, in any arrival order.
CREATE TABLE IF NOT EXISTS order_facts (
    order_id      uuid PRIMARY KEY,
    customer_id   text,
    restaurant_id text,
    total         bigint,
    created_at    timestamptz,
    delivered_at  timestamptz,
    cancelled_at  timestamptz,
    cancel_reason text
);
CREATE INDEX IF NOT EXISTS order_facts_by_restaurant ON order_facts (restaurant_id);

CREATE TABLE IF NOT EXISTS order_fact_items (
    order_id uuid   NOT NULL,
    dish_id  text   NOT NULL,
    name     text   NOT NULL,
    qty      int    NOT NULL,
    price    bigint NOT NULL,
    PRIMARY KEY (order_id, dish_id)
);

-- Messages no consumer could process.
CREATE TABLE IF NOT EXISTS dead_letters (
    topic        text   NOT NULL,
    partition    int    NOT NULL,
    "offset"     bigint NOT NULL,
    consumer     text   NOT NULL,
    error        text   NOT NULL,
    payload      bytea,
    received_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, partition, "offset", consumer)
);
