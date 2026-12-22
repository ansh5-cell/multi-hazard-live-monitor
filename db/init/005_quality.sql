-- Phase 6: one row per Kafka message the processor handled, with its outcome.
--
-- Written in the SAME transaction as the event itself, and keyed by the
-- message's position in Kafka (topic, partition, offset). If the processor
-- crashes and reads a message again, ON CONFLICT DO NOTHING skips the second
-- row, so every message is counted exactly once in the quality report.
CREATE TABLE IF NOT EXISTS quality_log (
    topic        TEXT        NOT NULL,
    "partition"  INTEGER     NOT NULL,
    "offset"     BIGINT      NOT NULL,
    source       TEXT        NOT NULL,
    outcome      TEXT        NOT NULL
        CHECK (outcome IN ('inserted', 'updated', 'unchanged', 'skipped', 'dead_letter')),
    -- Why it was skipped or dead-lettered (empty for stored events)
    reason       TEXT,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (topic, "partition", "offset")
);

CREATE INDEX IF NOT EXISTS quality_log_processed_at_idx ON quality_log (processed_at);
