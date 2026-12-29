"""Tests for the star schema and its incremental loader.

Need the Postgres container; skipped otherwise. Each test runs in a
transaction that is rolled back. load_once normally commits, so the tests
swap in a version of the connection whose commit does nothing.
"""

import json
from decimal import Decimal

import psycopg
import pytest

from common.config import postgres_connection_string
from processor.star_loader import LOADER_NAME, load_once
from processor.warehouse import apply_schema


class NoCommit:
    """Wraps a connection so commit() is skipped (the test rolls back at the end)."""

    def __init__(self, connection):
        self.connection = connection

    def execute(self, *args, **kwargs):
        return self.connection.execute(*args, **kwargs)

    def commit(self):
        pass


@pytest.fixture
def connection():
    try:
        conn = psycopg.connect(postgres_connection_string(), connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("Postgres is not running (start it with: docker compose up -d)")
    apply_schema(conn)
    # Start each test from an empty fact table (undone by the rollback)
    conn.execute("DELETE FROM fact_hazard_events")
    conn.execute("DELETE FROM star_load_state WHERE loader_name = %s", (LOADER_NAME,))
    yield NoCommit(conn)
    conn.rollback()
    conn.close()


def add_event(conn, event_id, source, hazard_type, region="CA", payload=None,
              severity=2, ends_at=None, status="active"):
    conn.execute(
        """
        INSERT INTO hazard_events (
            event_id, source, hazard_type, severity, title, latitude, longitude,
            event_time, updated_at, ingested_at, ends_at, status, region, raw_payload
        ) VALUES (%s, %s, %s, %s, 'test', 36.0, -120.0,
                  '2026-12-21T23:30:00+00:00', '2026-12-21T23:30:00+00:00', now(),
                  %s, %s, %s, %s)
        """,
        (event_id, source, hazard_type, severity, ends_at, status, region,
         json.dumps(payload or {"properties": {}})),
    )


def fact(conn, event_id):
    return conn.execute(
        """
        SELECT f.date_key, r.region_code, t.hazard_type, f.magnitude, f.fire_power_mw,
               f.duration_hours, f.alert_name, f.is_cancelled, f.in_cluster, f.event_hour_utc
        FROM fact_hazard_events f
        JOIN dim_region r USING (region_key)
        JOIN dim_hazard_type t USING (hazard_type_key)
        WHERE f.event_id = %s
        """,
        (event_id,),
    ).fetchone()


def test_dimensions_are_filled(connection):
    regions = connection.execute("SELECT count(*) FROM dim_region").fetchone()[0]
    assert regions == 59  # 56 Census states/territories + Marine + Outside US + Unknown
    types = connection.execute("SELECT count(*) FROM dim_hazard_type").fetchone()[0]
    assert types == 3


def test_dim_date_knows_the_calendar(connection):
    row = connection.execute(
        "SELECT day_name, is_weekend, quarter FROM dim_date WHERE date_key = 20261219"
    ).fetchone()
    assert row == ("Saturday", True, 4)


def test_each_source_gets_its_own_measure(connection):
    add_event(connection, "test:quake", "usgs", "earthquake", payload={"properties": {"mag": 4.2}})
    add_event(connection, "test:fire", "firms", "wildfire", payload={"properties": {"frp": "12.5"}})
    add_event(connection, "test:alert", "nws", "weather_alert",
              payload={"properties": {"event": "Wind Advisory"}},
              ends_at="2026-12-22T05:30:00+00:00")
    load_once(connection)

    quake = fact(connection, "test:quake")
    assert quake[:4] == (20261221, "CA", "earthquake", Decimal("4.2"))
    assert quake[9] == 23  # 11:30 PM UTC
    assert fact(connection, "test:fire")[4] == Decimal("12.5")
    alert = fact(connection, "test:alert")
    assert alert[5] == 6  # 23:30 to 05:30 = 6 hours
    assert alert[6] == "Wind Advisory"


def test_an_unexpected_region_lands_on_unknown(connection):
    add_event(connection, "test:odd", "usgs", "earthquake", region=None)
    load_once(connection)
    assert fact(connection, "test:odd")[1] == "Unknown"


def test_loading_again_changes_nothing(connection):
    add_event(connection, "test:quake", "usgs", "earthquake")
    load_once(connection)
    # Count only this test's event: the live pipeline may be adding others meanwhile
    count_sql = "SELECT count(*) FROM fact_hazard_events WHERE event_id = 'test:quake'"
    before = connection.execute(count_sql).fetchone()[0]
    load_once(connection)
    after = connection.execute(count_sql).fetchone()[0]
    assert before == after == 1


def test_an_updated_event_overwrites_its_fact_row(connection):
    add_event(connection, "test:alert", "nws", "weather_alert")
    load_once(connection)
    connection.execute(
        "UPDATE hazard_events SET status = 'cancelled', last_written_at = now() WHERE event_id = 'test:alert'"
    )
    load_once(connection)
    assert fact(connection, "test:alert")[7] is True
    count = connection.execute(
        "SELECT count(*) FROM fact_hazard_events WHERE event_id = 'test:alert'"
    ).fetchone()[0]
    assert count == 1


def test_joining_a_cluster_is_picked_up(connection):
    add_event(connection, "test:fire", "firms", "wildfire")
    load_once(connection)
    assert fact(connection, "test:fire")[8] is False
    cluster_id = connection.execute(
        """
        INSERT INTO cluster_alerts (center_latitude, center_longitude, first_event_time,
            last_event_time, closes_at, event_count, hazard_types, max_severity)
        VALUES (36, -120, now(), now(), now(), 1, '{wildfire}', 2) RETURNING cluster_id
        """
    ).fetchone()[0]
    connection.execute(
        "INSERT INTO cluster_members (cluster_id, event_id) VALUES (%s, 'test:fire')", (cluster_id,)
    )
    load_once(connection)
    assert fact(connection, "test:fire")[8] is True


def test_fact_rows_match_the_source_table(connection):
    add_event(connection, "test:a", "usgs", "earthquake")
    add_event(connection, "test:b", "firms", "wildfire")
    load_once(connection)
    source_count = connection.execute("SELECT count(*) FROM hazard_events").fetchone()[0]
    fact_count = connection.execute("SELECT count(*) FROM fact_hazard_events").fetchone()[0]
    assert fact_count == source_count
