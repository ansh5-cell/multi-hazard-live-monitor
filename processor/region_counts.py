"""Saves a snapshot of the region_activity view into region_counts every minute.

Run from the project root:  python -m processor.region_counts
"""

import signal
import time

import psycopg

from common.config import postgres_connection_string
from common.metrics import LAST_SUCCESS, start_metrics_server
from processor.warehouse import apply_schema

SNAPSHOT_EVERY_SECONDS = 60
KEEP_SNAPSHOTS_DAYS = 7

# date_trunc rounds the time down to the minute, and ON CONFLICT DO NOTHING
# skips a minute that was already saved, so restarts never duplicate rows.
SAVE_SNAPSHOT_SQL = """
    INSERT INTO region_counts (snapshot_at, region, hazard_type, events_1h, events_6h, events_24h)
    SELECT date_trunc('minute', now()), region, hazard_type, events_1h, events_6h, events_24h
    FROM region_activity
    ON CONFLICT (snapshot_at, region, hazard_type) DO NOTHING
"""

# Old snapshots are deleted so the table does not grow forever
DELETE_OLD_SQL = f"""
    DELETE FROM region_counts WHERE snapshot_at < now() - interval '{KEEP_SNAPSHOTS_DAYS} days'
"""


def save_snapshot(connection):
    """Save one snapshot. Returns how many rows were written."""
    rows_written = connection.execute(SAVE_SNAPSHOT_SQL).rowcount
    connection.execute(DELETE_OLD_SQL)
    connection.commit()
    return rows_written


def treat_sigterm_like_ctrl_c(signal_number, frame):
    raise KeyboardInterrupt


def main():
    signal.signal(signal.SIGTERM, treat_sigterm_like_ctrl_c)
    start_metrics_server()
    connection = psycopg.connect(postgres_connection_string())
    apply_schema(connection)
    print(f"region-counts: saving a snapshot every {SNAPSHOT_EVERY_SECONDS} seconds.")
    try:
        while True:
            rows = save_snapshot(connection)
            LAST_SUCCESS.labels("region-counts").set_to_current_time()
            print(f"region-counts: saved {rows} region/hazard rows.")
            time.sleep(SNAPSHOT_EVERY_SECONDS)
    except KeyboardInterrupt:
        print("region-counts: stopping.")
    finally:
        connection.close()


if __name__ == "__main__":
    main()
