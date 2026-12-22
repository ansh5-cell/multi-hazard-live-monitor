-- Phase 7: cluster alerts (several hazard types close together in place and time).

-- One row per cluster. The numbers are recalculated from its members every
-- time a member is added or changes, so they are always consistent.
CREATE TABLE IF NOT EXISTS cluster_alerts (
    cluster_id        BIGSERIAL PRIMARY KEY,
    center_latitude   DOUBLE PRECISION NOT NULL,
    center_longitude  DOUBLE PRECISION NOT NULL,
    region            TEXT,                -- the most common region among members
    first_event_time  TIMESTAMPTZ NOT NULL,
    last_event_time   TIMESTAMPTZ NOT NULL,
    -- The cluster stays "open" (can still grow) until this time:
    -- last_event_time + the cluster window
    closes_at         TIMESTAMPTZ NOT NULL,
    event_count       INTEGER NOT NULL,
    hazard_types      TEXT[] NOT NULL,     -- e.g. {weather_alert,wildfire}
    max_severity      SMALLINT NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Which events belong to which cluster. The primary key means adding the
-- same event twice (for example after a crash and re-read) does nothing.
CREATE TABLE IF NOT EXISTS cluster_members (
    cluster_id  BIGINT NOT NULL REFERENCES cluster_alerts (cluster_id),
    event_id    TEXT   NOT NULL REFERENCES hazard_events (event_id),
    added_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (cluster_id, event_id)
);

CREATE INDEX IF NOT EXISTS cluster_members_event_idx ON cluster_members (event_id);
-- Finding events near a point starts with a latitude/longitude box
CREATE INDEX IF NOT EXISTS hazard_events_lat_lon_idx ON hazard_events (latitude, longitude);

-- Clusters with an open/closed status worked out from the current time
CREATE OR REPLACE VIEW cluster_status AS
SELECT
    *,
    CASE WHEN closes_at > now() THEN 'open' ELSE 'closed' END AS status
FROM cluster_alerts;
