-- Phase 1 only: a tiny table that proves the full path
-- producer -> Redpanda -> consumer -> Postgres works.

CREATE TABLE IF NOT EXISTS hello_messages (
    -- The PRIMARY KEY makes message_id unique. If the same message is
    -- processed twice, the second insert is skipped (see ON CONFLICT in
    -- processor/hello_consumer.py). This is a small preview of how we
    -- will deduplicate real hazard events later.
    message_id   TEXT PRIMARY KEY,
    text         TEXT NOT NULL,
    sent_at      TIMESTAMPTZ NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset    BIGINT NOT NULL,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
