-- Tables owned by the application. Everything is idempotent, so the example can be run repeatedly.

-- The postgres-es 0.5 events table, exactly as in its db/init.sql. postgres-es does not create it.
CREATE TABLE IF NOT EXISTS events
(
    aggregate_type text                         NOT NULL,
    aggregate_id   text                         NOT NULL,
    sequence       bigint CHECK (sequence >= 0) NOT NULL,
    event_type     text                         NOT NULL,
    event_version  text                         NOT NULL,
    payload        json                         NOT NULL,
    metadata       json                         NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id, sequence)
);

-- The read model written by the `order_summary` event handler.
CREATE TABLE IF NOT EXISTS order_summary
(
    order_id    text PRIMARY KEY,
    customer    text        NOT NULL,
    total_cents bigint      NOT NULL,
    status      text        NOT NULL,
    updated_at  timestamptz NOT NULL
);
