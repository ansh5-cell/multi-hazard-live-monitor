"""Everything the dashboard reads from Postgres, as plain functions.

Kept apart from the Streamlit page (dashboard/app.py) so the SQL and filter
logic can be tested without a browser. The dashboard only ever READS.
"""

import pandas as pd
import psycopg

from common.config import postgres_connection_string

TIME_WINDOWS = {"Last hour": 1, "Last 6 hours": 6, "Last 24 hours": 24, "Last 7 days": 168}
ALL_HAZARD_TYPES = ["earthquake", "weather_alert", "wildfire"]
MAX_MAP_POINTS = 20000


def run_query(sql, params=None):
    """Run one read-only query and return the rows as a pandas DataFrame."""
    with psycopg.connect(postgres_connection_string(), autocommit=True) as connection:
        cursor = connection.execute(sql, params)
        columns = [column.name for column in cursor.description]
        return pd.DataFrame(cursor.fetchall(), columns=columns)


def build_events_query(window_hours, hazard_types, min_severity, region=None):
    """SQL + parameters for the events shown on the map.

    "In the window" means the event was happening at some point in it: an
    earthquake or fire that occurred in it, or a weather alert still in
    effect during it (an alert issued 2 days ago that ends tomorrow counts).
    """
    sql = """
        SELECT event_id, hazard_type, severity, title, latitude, longitude,
               event_time, ends_at, status, region, revision
        FROM hazard_events
        WHERE status <> 'cancelled'
          AND coalesce(ends_at, event_time) >= now() - make_interval(hours => %(window_hours)s)
          AND event_time <= now()
          AND hazard_type = ANY(%(hazard_types)s)
          AND severity >= %(min_severity)s
    """
    params = {
        "window_hours": window_hours,
        "hazard_types": list(hazard_types),
        "min_severity": min_severity,
        "limit": MAX_MAP_POINTS,
    }
    if region:
        sql += "  AND region = %(region)s\n"
        params["region"] = region
    # Most severe first, so if we ever hit the limit the weakest points are dropped
    sql += "ORDER BY severity DESC, event_time DESC LIMIT %(limit)s"
    return sql, params


def load_events(window_hours, hazard_types, min_severity, region=None):
    if not hazard_types:
        return pd.DataFrame()
    sql, params = build_events_query(window_hours, hazard_types, min_severity, region)
    return run_query(sql, params)


def load_regions():
    """Every region that has at least one event, for the filter list."""
    rows = run_query("SELECT DISTINCT region FROM hazard_events WHERE region IS NOT NULL ORDER BY region")
    return rows["region"].tolist() if not rows.empty else []


def load_clusters(include_closed=False):
    sql = """
        SELECT cluster_id, status, region, event_count, hazard_types, max_severity,
               center_latitude, center_longitude, first_event_time, last_event_time
        FROM cluster_status
    """
    if not include_closed:
        sql += " WHERE status = 'open'"
    sql += " ORDER BY max_severity DESC, event_count DESC"
    return run_query(sql)


def load_cluster_members(cluster_id):
    return run_query(
        """
        SELECT e.hazard_type, e.severity, e.title, e.event_time, e.region, e.status
        FROM cluster_members m
        JOIN hazard_events e ON e.event_id = m.event_id
        WHERE m.cluster_id = %s
        ORDER BY e.event_time
        """,
        (cluster_id,),
    )


def load_region_activity(limit=15):
    return run_query(
        """
        SELECT region, hazard_type, events_1h, events_6h, events_24h
        FROM region_activity
        ORDER BY events_24h DESC
        LIMIT %s
        """,
        (limit,),
    )


def load_activity_history(hours=24):
    """Events in the last hour, per hazard type, at each saved minute snapshot."""
    history = run_query(
        """
        SELECT snapshot_at, hazard_type, sum(events_1h) AS events_last_hour
        FROM region_counts
        WHERE snapshot_at > now() - make_interval(hours => %s)
        GROUP BY snapshot_at, hazard_type
        ORDER BY snapshot_at
        """,
        (hours,),
    )
    return to_wide_history(history)


def to_wide_history(history):
    """One column per hazard type, one row per snapshot: the shape line charts want."""
    if history.empty:
        return history
    wide = history.pivot(index="snapshot_at", columns="hazard_type", values="events_last_hour")
    return wide.fillna(0).astype(int)
