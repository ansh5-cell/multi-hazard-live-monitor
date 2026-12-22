-- Phase 5: rolling window counts per region.

CREATE INDEX IF NOT EXISTS hazard_events_region_idx ON hazard_events (region);

-- region_activity: how many events happened in each region in the last
-- 1, 6 and 24 hours, split by hazard type.
--
-- Windows use event_time (when it HAPPENED), not when we received it, so a
-- fire detected at 2 PM but delivered at 5 PM still counts in the 2 PM hour.
-- Because this is a view, it is recomputed from the table on every query:
-- a late event is counted correctly whenever it arrives (no watermark needed).
--
-- Deleted earthquakes (status cancelled, source usgs) are excluded because
-- they turned out not to be real. Cancelled or expired weather alerts DID
-- happen, so they still count.
CREATE OR REPLACE VIEW region_activity AS
SELECT
    region,
    hazard_type,
    count(*) FILTER (WHERE event_time > now() - interval '1 hour')  AS events_1h,
    count(*) FILTER (WHERE event_time > now() - interval '6 hours') AS events_6h,
    count(*)                                                        AS events_24h
FROM hazard_events
WHERE event_time > now() - interval '24 hours'
  AND region IS NOT NULL
  AND NOT (source = 'usgs' AND status = 'cancelled')
GROUP BY region, hazard_type;

-- region_counts: a snapshot of region_activity saved every minute, so we keep
-- a history of how activity changed over time (for charts).
CREATE TABLE IF NOT EXISTS region_counts (
    snapshot_at  TIMESTAMPTZ NOT NULL,   -- rounded down to the minute
    region       TEXT NOT NULL,
    hazard_type  TEXT NOT NULL,
    events_1h    INTEGER NOT NULL,
    events_6h    INTEGER NOT NULL,
    events_24h   INTEGER NOT NULL,
    -- One row per region and hazard type per minute: a restart within the
    -- same minute cannot create a second copy.
    PRIMARY KEY (snapshot_at, region, hazard_type)
);
