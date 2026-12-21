-- Phase 3: weather alerts.

-- New common-schema field (approved): when a hazard stops being in effect.
-- Weather alerts have one; earthquakes leave it empty (NULL).
ALTER TABLE hazard_events        ADD COLUMN IF NOT EXISTS ends_at TIMESTAMPTZ;
ALTER TABLE hazard_event_history ADD COLUMN IF NOT EXISTS ends_at TIMESTAMPTZ;

-- NWS gives every update a NEW alert id that "references" older ids.
-- This table remembers, for every alert id we have processed, which of OUR
-- events it belongs to, so the next update in the chain can find its event.
CREATE TABLE IF NOT EXISTS nws_alert_lineage (
    alert_id     TEXT PRIMARY KEY,          -- the NWS alert id (urn:oid:...)
    event_id     TEXT NOT NULL,             -- our event_id for the whole chain
    first_sent   TIMESTAMPTZ NOT NULL,      -- when the first alert of the chain was sent
    recorded_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Cache of NWS zone center points. 98% of alerts have no coordinates, only
-- zone codes, so we look each zone up ONCE and keep its center here.
CREATE TABLE IF NOT EXISTS nws_zones (
    zone_id     TEXT PRIMARY KEY,           -- e.g. AZZ537
    name        TEXT,
    state       TEXT,                       -- NULL for marine zones
    zone_type   TEXT,                       -- public, coastal, offshore, county, fire, ...
    latitude    DOUBLE PRECISION,           -- NULL if NWS has no shape for this zone
    longitude   DOUBLE PRECISION,
    fetched_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
