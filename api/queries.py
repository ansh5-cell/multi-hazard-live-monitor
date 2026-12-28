"""Every SQL query the API runs, as plain functions.

Each function takes an open connection, so the tests can hand in their own.
Values from the URL are always passed as parameters, never pasted into the SQL,
so a request cannot change what the query does (SQL injection).
"""

EVENT_COLUMNS = """
    event_id, source, hazard_type, severity, title, latitude, longitude,
    region, event_time, updated_at, ends_at, status, revision
"""


def build_events_query(hours, min_severity, limit, hazard_type=None, state=None, after=None):
    """SQL + parameters for one page of events, newest first.

    "In the last N hours" means the same as on the dashboard: an earthquake or
    fire that happened in that time, or a weather alert that was still in effect
    during it (even if it was issued earlier).

    after is the (event_time, event_id) of the last event on the previous page.
    """
    sql = f"""
        SELECT {EVENT_COLUMNS}
        FROM hazard_events
        WHERE status <> 'cancelled'
          AND coalesce(ends_at, event_time) >= now() - make_interval(hours => %(hours)s)
          AND event_time <= now()
          AND severity >= %(min_severity)s
    """
    params = {"hours": hours, "min_severity": min_severity, "limit": limit}
    if hazard_type is not None:
        sql += "  AND hazard_type = %(hazard_type)s\n"
        params["hazard_type"] = hazard_type
    if state is not None:
        sql += "  AND region = %(state)s\n"
        params["state"] = state
    if after is not None:
        # Compares the time first, and the id only when two times are equal.
        # Many fires share the exact same time, so time alone would skip some.
        sql += "  AND (event_time, event_id) < (%(after_time)s, %(after_id)s)\n"
        params["after_time"], params["after_id"] = after
    sql += "ORDER BY event_time DESC, event_id DESC LIMIT %(limit)s"
    return sql, params


def load_events(connection, **filters):
    sql, params = build_events_query(**filters)
    return connection.execute(sql, params).fetchall()


def load_event(connection, event_id):
    """One event's current version, or None if we do not have it."""
    return connection.execute(
        f"SELECT {EVENT_COLUMNS} FROM hazard_events WHERE event_id = %s", (event_id,)
    ).fetchone()


def load_event_history(connection, event_id):
    """Every version we stored of one event, oldest first."""
    return connection.execute(
        """
        SELECT revision, status, severity, title, latitude, longitude,
               event_time, ends_at, updated_at, recorded_at
        FROM hazard_event_history
        WHERE event_id = %s
        ORDER BY updated_at
        """,
        (event_id,),
    ).fetchall()


def load_active_clusters(connection):
    """Clusters that can still grow, most serious first."""
    return connection.execute(
        """
        SELECT cluster_id, region, center_latitude, center_longitude, event_count,
               hazard_types, max_severity, first_event_time, last_event_time, closes_at
        FROM cluster_status
        WHERE status = 'open'
        ORDER BY max_severity DESC, event_count DESC, cluster_id
        """
    ).fetchall()


def load_region_activity(connection, state=None):
    """Events per region and hazard type in the last 1, 6 and 24 hours."""
    sql = "SELECT region, hazard_type, events_1h, events_6h, events_24h FROM region_activity"
    params = {}
    if state is not None:
        sql += " WHERE region = %(state)s"
        params["state"] = state
    sql += " ORDER BY events_24h DESC, region, hazard_type"
    return connection.execute(sql, params).fetchall()
