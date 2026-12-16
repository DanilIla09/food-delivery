-- Applied to EVERY service database: transactional outbox + idempotent inbox.

-- Events are written here in the same transaction as the business change.
-- A relay publishes them to Kafka afterwards, so "changed the DB but lost the
-- event" (the dual-write problem) is impossible.
CREATE TABLE IF NOT EXISTS outbox (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic        text        NOT NULL,
    key          text        NOT NULL,          -- Kafka partition key = order id
    event_type   text        NOT NULL,
    payload      bytea       NOT NULL,          -- Avro with schema id prefix
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
-- Partial index: stays tiny, because it covers only the unpublished tail.
CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Kafka delivers at least once. The id of each handled event is stored in the
-- same transaction as its effect, so a redelivery is detected and skipped.
CREATE TABLE IF NOT EXISTS inbox (
    event_id     uuid PRIMARY KEY,
    event_type   text        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now()
);
