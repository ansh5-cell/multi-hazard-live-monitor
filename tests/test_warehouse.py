"""Tests for dedup and updates in Postgres.

These need the Postgres container running (docker compose up -d). If it is not
reachable, they are skipped instead of failing.

Each test runs inside a transaction that is rolled back at the end, so the
tests never leave rows behind in your real tables.
"""

from datetime import datetime

import psycopg
import pytest

from common.config import postgres_connection_string
from processor.warehouse import apply_schema, upsert_hazard_event


@pytest.fixture
def connection():
    try:
        conn = psycopg.connect(postgres_connection_string(), connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("Postgres is not running (start it with: docker compose up -d)")
    apply_schema(conn)
    yield conn
    conn.rollback()  # throw away everything the test wrote
    conn.close()


def make_event(updated_at="2026-12-20T10:00:00+00:00", severity=2, status="active"):
    return {
        "event_id": "test:quake-1",
        "source": "test",
        "hazard_type": "earthquake",
        "severity": severity,
        "title": "Test quake",
        "latitude": 40.1,
        "longitude": -88.2,
        "event_time": "2026-12-20T09:59:00+00:00",
        "updated_at": updated_at,
        "ingested_at": "2026-12-20T10:00:05+00:00",
        "ends_at": None,
        "status": status,
        "region": None,
        "raw_payload": {"note": "test"},
    }


def fetch_current(conn):
    return conn.execute(
        "SELECT severity, status, revision, ingested_at FROM hazard_events WHERE event_id = %s",
        ("test:quake-1",),
    ).fetchone()


def count_history(conn):
    return conn.execute(
        "SELECT count(*) FROM hazard_event_history WHERE event_id = %s", ("test:quake-1",)
    ).fetchone()[0]


def test_first_time_inserts(connection):
    assert upsert_hazard_event(connection, make_event()) == "inserted"
    severity, status, revision, _ = fetch_current(connection)
    assert (severity, status, revision) == (2, "active", 1)
    assert count_history(connection) == 1


def test_exact_duplicate_changes_nothing(connection):
    upsert_hazard_event(connection, make_event())
    assert upsert_hazard_event(connection, make_event()) == "unchanged"
    assert fetch_current(connection)[2] == 1  # still revision 1
    assert count_history(connection) == 1


def test_newer_version_updates_and_keeps_history(connection):
    upsert_hazard_event(connection, make_event())
    newer = make_event(updated_at="2026-12-20T10:30:00+00:00", severity=3)
    newer["ingested_at"] = "2026-12-20T10:30:05+00:00"
    assert upsert_hazard_event(connection, newer) == "updated"

    severity, status, revision, ingested_at = fetch_current(connection)
    assert (severity, status, revision) == (3, "updated", 2)
    # ingested_at keeps the FIRST time we saw the event
    assert ingested_at == datetime.fromisoformat("2026-12-20T10:00:05+00:00")
    assert count_history(connection) == 2


def test_older_version_arriving_late_is_ignored(connection):
    upsert_hazard_event(connection, make_event(updated_at="2026-12-20T10:30:00+00:00", severity=3))
    late_old_version = make_event(updated_at="2026-12-20T10:00:00+00:00", severity=2)
    assert upsert_hazard_event(connection, late_old_version) == "unchanged"
    assert fetch_current(connection)[0] == 3  # newer severity survives


def test_cancellation_is_recorded(connection):
    upsert_hazard_event(connection, make_event())
    cancelled = make_event(updated_at="2026-12-20T11:00:00+00:00", status="cancelled")
    assert upsert_hazard_event(connection, cancelled) == "updated"
    assert fetch_current(connection)[1] == "cancelled"
