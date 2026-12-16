CREATE TABLE IF NOT EXISTS accounts (
    customer_id text   PRIMARY KEY,
    balance     bigint NOT NULL DEFAULT 0 CHECK (balance >= 0)   -- last line of defence
);

CREATE TABLE IF NOT EXISTS payments (
    order_id    uuid        PRIMARY KEY,          -- one order is charged at most once
    customer_id text        NOT NULL,
    amount      bigint      NOT NULL CHECK (amount > 0),
    status      text        NOT NULL CHECK (status IN ('CHARGED','FAILED','REFUNDED')),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- Append-only journal. Invariant: accounts.balance = sum(ledger.amount).
CREATE TABLE IF NOT EXISTS ledger (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id text        NOT NULL,
    order_id    uuid,
    kind        text        NOT NULL CHECK (kind IN ('TOPUP','CHARGE','REFUND')),
    amount      bigint      NOT NULL,             -- signed
    at          timestamptz NOT NULL DEFAULT now(),
    UNIQUE (order_id, kind)
);
CREATE INDEX IF NOT EXISTS ledger_by_customer ON ledger (customer_id, id DESC);
