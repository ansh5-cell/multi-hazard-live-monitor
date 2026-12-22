"""Tests for the region_activity view (rolling 1h / 6h / 24h counts).

Need the Postgres container; skipped otherwise. Everything runs inside one
transaction that is rolled back, and now() stays fixed inside a transaction,
so the times below are exact.
"""

import psycopg
import pytest

from common.config import postgres_connection_string
from processor.region_counts import SAVE_SNAPSHOT_SQL
from processor.warehouse import apply_schema

TEST_REGION = "TEST-REGION"


@pytest.fixture
def connection():
    try:
        conn = psycopg.connect(postgres_connection_string(), connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("Postgres is not running (start it with: docker compose up -d)")
    apply_schema(conn)
    yield conn
    conn.rollback()
    conn.close()


def add_event(conn, event_id, hours_ago, hazard_type="earthquake", source="usgs",
              status="active", ingested_hours_ago=None):
    if ingested_hours_ago is None:
        ingested_hours_ago = hours_ago
    conn.execute(
        """
        INSERT INTO hazard_events (
            event_id, source, hazard_type, severity, title, latitude, longitude,
            event_time, updated_at, ingested_at, status, region, raw_payload
        ) VALUES (
            %s, %s, %s, 1, 'test', 0, 0,
            now() - make_interval(secs => %s * 3600),
            now() - make_interval(secs => %s * 3600),
            now() - make_interval(secs => %s * 3600),
            %s, %s, '{}'
        )
        """,
        (event_id, source, hazard_type, hours_ago, hours_ago, ingested_hours_ago, status, TEST_REGION),
    )


def counts(conn, hazard_type="earthquake"):
    row = conn.execute(
        "SELECT events_1h, events_6h, events_24h FROM region_activity "
        "WHERE region = %s AND hazard_type = %s",
        (TEST_REGION, hazard_type),
    ).fetchone()
    return row or (0, 0, 0)


def test_events_land_in_the_right_windows(connection):
    add_event(connection, "t:30min", 0.5)
    add_event(connection, "t:3h", 3)
    add_event(connection, "t:12h", 12)
    add_event(connection, "t:30h", 30)  # too old for any window
    assert counts(connection) == (1, 2, 3)


def test_late_event_is_counted_by_when_it_happened(connection):
    # Happened 30 minutes ago but only reached us just now (like a FIRMS pass)
    add_event(connection, "t:late", 0.5, ingested_hours_ago=0)
    # Happened 5 hours ago, reached us just now: NOT in the 1-hour window
    add_event(connection, "t:very-late", 5, ingested_hours_ago=0)
    assert counts(connection) == (1, 2, 2)


def test_deleted_earthquakes_are_not_counted(connection):
    add_event(connection, "t:real", 1.5)
    add_event(connection, "t:deleted", 1.5, status="cancelled")
    assert counts(connection)[2] == 1


def test_cancelled_weather_alerts_still_count(connection):
    add_event(connection, "t:alert", 2, hazard_type="weather_alert", source="nws", status="cancelled")
    assert counts(connection, "weather_alert") == (0, 1, 1)


def test_hazard_types_are_counted_separately(connection):
    add_event(connection, "t:quake", 1.5)
    add_event(connection, "t:fire", 1.5, hazard_type="wildfire", source="firms")
    assert counts(connection, "earthquake")[2] == 1
    assert counts(connection, "wildfire")[2] == 1


def test_snapshot_is_saved_once_per_minute(connection):
    add_event(connection, "t:snap", 0.5)
    connection.execute(SAVE_SNAPSHOT_SQL)
    connection.execute(SAVE_SNAPSHOT_SQL)  # same minute: must not duplicate
    saved = connection.execute(
        "SELECT count(*) FROM region_counts WHERE region = %s AND snapshot_at = date_trunc('minute', now())",
        (TEST_REGION,),
    ).fetchone()[0]
    assert saved == 1
