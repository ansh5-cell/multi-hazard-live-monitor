-- Phase 2: the core warehouse tables.
-- Everything uses IF NOT EXISTS, so running this file again changes nothing.

-- Bronze layer: every raw message exactly as it arrived, for auditing and replay.
CREATE TABLE IF NOT EXISTS raw_events (
    raw_event_id     BIGSERIAL PRIMARY KEY,
    topic            TEXT NOT NULL,
    kafka_partition  INTEGER NOT NULL,
    kafka_offset     BIGINT NOT NULL,
    source           TEXT,
    source_event_id  TEXT,
    payload          JSONB NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- A Kafka message is identified by (topic, partition, offset). If the
    -- processor re-reads a message after a crash, this stops a second copy.
    UNIQUE (topic, kafka_partition, kafka_offset)
);

-- Current state: exactly ONE row per real-world event, always its newest version.
CREATE TABLE IF NOT EXISTS hazard_events (
    event_id         TEXT PRIMARY KEY,           -- e.g. usgs:aka2026zcsyjg
    source           TEXT NOT NULL,
    hazard_type      TEXT NOT NULL,
    severity         SMALLINT NOT NULL CHECK (severity BETWEEN 1 AND 5),
    title            TEXT NOT NULL,
    latitude         DOUBLE PRECISION NOT NULL,
    longitude        DOUBLE PRECISION NOT NULL,
    event_time       TIMESTAMPTZ NOT NULL,       -- when it happened
    updated_at       TIMESTAMPTZ NOT NULL,       -- when the SOURCE last revised it
    ingested_at      TIMESTAMPTZ NOT NULL,       -- when WE first saw it (never changes)
    status           TEXT NOT NULL CHECK (status IN ('active', 'updated', 'cancelled')),
    region           TEXT,
    raw_payload      JSONB NOT NULL,
    revision         INTEGER NOT NULL DEFAULT 1, -- 1 = first version, 2 = first revision, ...
    last_written_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Most questions are "what happened in the last N hours", so index event_time.
CREATE INDEX IF NOT EXISTS hazard_events_event_time_idx ON hazard_events (event_time);

-- History: one row per version of each event, so revisions are never lost.
CREATE TABLE IF NOT EXISTS hazard_event_history (
    history_id   BIGSERIAL PRIMARY KEY,
    event_id     TEXT NOT NULL REFERENCES hazard_events (event_id),
    revision     INTEGER NOT NULL,
    severity     SMALLINT NOT NULL,
    title        TEXT NOT NULL,
    latitude     DOUBLE PRECISION NOT NULL,
    longitude    DOUBLE PRECISION NOT NULL,
    event_time   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL,
    status       TEXT NOT NULL,
    raw_payload  JSONB NOT NULL,
    recorded_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- The same version of the same event is recorded only once.
    UNIQUE (event_id, updated_at)
);
