"""Copies changed events from hazard_events into the star schema every few minutes.

Run from the project root:  python -m processor.star_loader         (keeps running)
                     or:    python -m processor.star_loader --once  (one load, then exit)

Incremental loading: we remember the time of the last load (the "high-water
mark") and only copy events written since then, instead of the whole table.
Every write is an upsert keyed by event_id, so loading a row twice is harmless.
"""

import argparse
import signal
import time

import psycopg

from common.config import STAR_LOAD_INTERVAL_SECONDS, postgres_connection_string
from common.metrics import LAST_SUCCESS, start_metrics_server
from processor.warehouse import apply_schema

LOADER_NAME = "fact_hazard_events"

# A processor transaction stamps last_written_at when it STARTS but becomes
# visible when it COMMITS, a moment later. Looking back a few extra minutes
# means a row like that is never missed. Re-loading a few rows costs nothing.
LOOKBACK = "5 minutes"

GET_MARK_SQL = "SELECT loaded_up_to FROM star_load_state WHERE loader_name = %s"

SAVE_MARK_SQL = """
    INSERT INTO star_load_state (loader_name, loaded_up_to) VALUES (%s, %s)
    ON CONFLICT (loader_name) DO UPDATE SET loaded_up_to = EXCLUDED.loaded_up_to
"""

# Which events to (re)load: written since the mark, or added to a cluster since
# the mark (joining a cluster changes in_cluster without touching hazard_events).
# With no mark yet (first run), everything is loaded.
LOAD_SQL = f"""
    WITH changed AS (
        SELECT event_id FROM hazard_events
        WHERE %(mark)s::timestamptz IS NULL
           OR last_written_at > %(mark)s::timestamptz - interval '{LOOKBACK}'
        UNION
        SELECT event_id FROM cluster_members
        WHERE %(mark)s::timestamptz IS NOT NULL
          AND added_at > %(mark)s::timestamptz - interval '{LOOKBACK}'
    )
    INSERT INTO fact_hazard_events (
        event_id, date_key, region_key, hazard_type_key, alert_name,
        event_time, event_hour_utc, latitude, longitude,
        severity, magnitude, fire_power_mw, duration_hours,
        revision_count, is_cancelled, in_cluster, loaded_at
    )
    SELECT
        e.event_id,
        -- Days are UTC days, so every row has exactly one date no matter where you are
        to_char(e.event_time AT TIME ZONE 'UTC', 'YYYYMMDD')::INTEGER,
        r.region_key,
        t.hazard_type_key,
        CASE WHEN e.source = 'nws' THEN e.raw_payload -> 'properties' ->> 'event' END,
        e.event_time,
        extract(hour FROM e.event_time AT TIME ZONE 'UTC'),
        e.latitude,
        e.longitude,
        e.severity,
        CASE WHEN e.source = 'usgs' THEN (e.raw_payload -> 'properties' ->> 'mag')::NUMERIC END,
        CASE WHEN e.source = 'firms' THEN (e.raw_payload -> 'properties' ->> 'frp')::NUMERIC END,
        CASE WHEN e.source = 'nws' AND e.ends_at IS NOT NULL
             THEN round((extract(epoch FROM e.ends_at - e.event_time) / 3600)::NUMERIC, 2) END,
        e.revision,
        e.status = 'cancelled',
        EXISTS (SELECT 1 FROM cluster_members m WHERE m.event_id = e.event_id),
        now()
    FROM changed c
    JOIN hazard_events e ON e.event_id = c.event_id
    -- An event whose region is empty or unexpected lands on the "Unknown" row
    JOIN dim_region r ON r.region_code = CASE
        WHEN EXISTS (SELECT 1 FROM dim_region x WHERE x.region_code = e.region) THEN e.region
        ELSE 'Unknown'
    END
    JOIN dim_hazard_type t ON t.hazard_type = e.hazard_type
    ON CONFLICT (event_id) DO UPDATE SET
        date_key        = EXCLUDED.date_key,
        region_key      = EXCLUDED.region_key,
        hazard_type_key = EXCLUDED.hazard_type_key,
        alert_name      = EXCLUDED.alert_name,
        event_time      = EXCLUDED.event_time,
        event_hour_utc  = EXCLUDED.event_hour_utc,
        latitude        = EXCLUDED.latitude,
        longitude       = EXCLUDED.longitude,
        severity        = EXCLUDED.severity,
        magnitude       = EXCLUDED.magnitude,
        fire_power_mw   = EXCLUDED.fire_power_mw,
        duration_hours  = EXCLUDED.duration_hours,
        revision_count  = EXCLUDED.revision_count,
        is_cancelled    = EXCLUDED.is_cancelled,
        in_cluster      = EXCLUDED.in_cluster,
        loaded_at       = EXCLUDED.loaded_at
"""


def load_once(connection):
    """Load everything changed since the last run. Returns the number of rows written."""
    row = connection.execute(GET_MARK_SQL, (LOADER_NAME,)).fetchone()
    mark = row[0] if row else None
    # The new mark is "now" as seen at the START of this load
    started_at = connection.execute("SELECT now()").fetchone()[0]
    rows_written = connection.execute(LOAD_SQL, {"mark": mark}).rowcount
    connection.execute(SAVE_MARK_SQL, (LOADER_NAME, started_at))
    # Rows and the new mark are saved together, or not at all
    connection.commit()
    return rows_written


def treat_sigterm_like_ctrl_c(signal_number, frame):
    """Docker stops containers with SIGTERM; handle it like Ctrl + C."""
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description="Load the star schema")
    parser.add_argument("--once", action="store_true", help="load once and exit")
    once = parser.parse_args().once

    signal.signal(signal.SIGTERM, treat_sigterm_like_ctrl_c)
    with psycopg.connect(postgres_connection_string()) as connection:
        apply_schema(connection)
        if once:
            print(f"Loaded {load_once(connection)} rows into fact_hazard_events.")
            return
        start_metrics_server()
        print(f"Loading the star schema every {STAR_LOAD_INTERVAL_SECONDS} seconds. Ctrl + C to stop.")
        try:
            while True:
                print(f"Loaded {load_once(connection)} new or changed rows into fact_hazard_events.")
                LAST_SUCCESS.labels("star-loader").set_to_current_time()
                time.sleep(STAR_LOAD_INTERVAL_SECONDS)
        except KeyboardInterrupt:
            print("Stopping.")


if __name__ == "__main__":
    main()
