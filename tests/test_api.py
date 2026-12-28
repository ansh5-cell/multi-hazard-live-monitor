"""Tests for the REST API.

The first part needs no database. The rest needs the Postgres container and is
skipped otherwise: each test adds its own events inside a transaction that is
rolled back, so nothing is left behind and live data is never touched. Live
events may be present too, so tests look for their own ids instead of counting.
"""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.rows import dict_row

from api.cursor import decode_cursor, encode_cursor
from api.database import make_pool
from api.main import app, get_connection
from api.queries import build_events_query
from common.config import postgres_connection_string
from processor.warehouse import apply_schema, upsert_hazard_event

NOW = datetime.now(timezone.utc)


# --- no database needed --------------------------------------------------------


def test_cursor_survives_a_round_trip():
    # Real NWS ids contain colons and dots, so the id must come back untouched
    event_id = "nws:urn:oid:2.49.0.1.840.0.abc"
    assert decode_cursor(encode_cursor(NOW, event_id)) == (NOW, event_id)


@pytest.mark.parametrize("bad_cursor", ["", "hello", "!!!", "é", "MjAyNi0xMi0yNg==", "bm8gc2VwYXJhdG9y"])
def test_broken_cursors_are_refused(bad_cursor):
    with pytest.raises(ValueError):
        decode_cursor(bad_cursor)


def test_values_go_in_as_parameters_not_pasted_text():
    attack = "CA'; DROP TABLE hazard_events; --"
    sql, params = build_events_query(24, 1, 10, state=attack)
    assert "DROP TABLE" not in sql
    assert params["state"] == attack


class BrokenPool:
    """Stands in for the real pool when Postgres is down."""

    @contextmanager
    def connection(self):
        raise psycopg.OperationalError("connection to host secret-host failed")
        yield


def test_database_down_gives_503_without_leaking_details():
    # TestClient without "with" skips the startup code, so no real pool is made
    app.state.pool = BrokenPool()
    client = TestClient(app)
    for path in ["/health", "/events", "/clusters/active"]:
        response = client.get(path)
        assert response.status_code == 503
        assert "secret-host" not in response.text


# --- with a real database ------------------------------------------------------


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


@pytest.fixture
def client(connection):
    """An API client whose requests all use this test's own transaction."""
    connection.row_factory = dict_row
    app.dependency_overrides[get_connection] = lambda: connection
    yield TestClient(app)
    app.dependency_overrides.clear()


def add_event(connection, event_id, minutes_ago=10, **changes):
    happened = NOW - timedelta(minutes=minutes_ago)
    event = {
        "event_id": event_id,
        "source": "usgs",
        "hazard_type": "earthquake",
        "severity": 3,
        "title": "M 4.2 - test",
        "latitude": 36.0,
        "longitude": -120.0,
        "event_time": happened,
        "updated_at": happened,
        "ingested_at": NOW,
        "ends_at": None,
        "status": "active",
        "region": "CA",
        "raw_payload": {},
    }
    event.update(changes)
    connection.row_factory = psycopg.rows.tuple_row  # what the processor's code expects
    upsert_hazard_event(connection, event)
    connection.row_factory = dict_row


def ids_from(client, **params):
    """The ids on EVERY page, by following next_cursor until the end."""
    ids = []
    params = dict(params)
    while True:
        page = client.get("/events", params=params).json()
        ids += [event["event_id"] for event in page["events"]]
        if page["next_cursor"] is None:
            return ids
        params["cursor"] = page["next_cursor"]


def test_health_is_ok(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "database": "ok"}


def test_filters(client, connection):
    add_event(connection, "test:ca-quake")
    add_event(connection, "test:tx-fire", hazard_type="wildfire", region="TX", severity=1)
    add_event(connection, "test:old", minutes_ago=60 * 30)

    everything = ids_from(client, limit=500)
    assert "test:ca-quake" in everything and "test:tx-fire" in everything
    assert "test:old" not in everything  # 30 hours ago, and the default is 24
    assert "test:old" in ids_from(client, hours=48, limit=500)

    # Lower case works too
    california = ids_from(client, state="ca", limit=500)
    assert "test:ca-quake" in california and "test:tx-fire" not in california

    fires = ids_from(client, hazard_type="wildfire", limit=500)
    assert "test:tx-fire" in fires and "test:ca-quake" not in fires

    severe = ids_from(client, min_severity=3, limit=500)
    assert "test:ca-quake" in severe and "test:tx-fire" not in severe


def test_cancelled_events_are_left_out_of_the_list_but_can_be_looked_up(client, connection):
    add_event(connection, "test:retracted")
    add_event(connection, "test:retracted", minutes_ago=5, status="cancelled")
    assert "test:retracted" not in ids_from(client, limit=500)
    assert client.get("/events/test:retracted").json()["status"] == "cancelled"


def test_alert_issued_long_ago_but_still_in_effect_is_listed(client, connection):
    add_event(
        connection, "test:long-alert", minutes_ago=60 * 48, source="nws",
        hazard_type="weather_alert", ends_at=NOW + timedelta(hours=3),
    )
    assert "test:long-alert" in ids_from(client, limit=500)


def test_paging_shows_every_event_once_even_with_equal_times(client, connection):
    # Fires from one satellite pass share the exact same time
    wanted = [f"test:fire-{number}" for number in range(7)]
    for event_id in wanted:
        add_event(connection, event_id, hazard_type="wildfire", region="GU")
    found = [event_id for event_id in ids_from(client, state="GU", limit=2) if event_id in wanted]
    assert found == sorted(wanted, reverse=True)


def test_new_events_while_paging_do_not_cause_repeats(client, connection):
    for number in range(4):
        add_event(connection, f"test:page-{number}", minutes_ago=10 + number, region="GU")
    first = client.get("/events", params={"state": "GU", "limit": 2}).json()
    add_event(connection, "test:just-arrived", minutes_ago=1, region="GU")
    second = client.get(
        "/events", params={"state": "GU", "limit": 2, "cursor": first["next_cursor"]}
    ).json()
    first_ids = {event["event_id"] for event in first["events"]}
    second_ids = {event["event_id"] for event in second["events"]}
    assert second["count"] > 0
    assert first_ids.isdisjoint(second_ids)


def test_event_detail_includes_its_history(client, connection):
    add_event(connection, "test:revised", severity=3)
    add_event(connection, "test:revised", minutes_ago=5, severity=4)
    event = client.get("/events/test:revised").json()
    assert event["severity"] == 4 and event["revision"] == 2
    assert [version["severity"] for version in event["history"]] == [3, 4]


def test_unknown_event_is_404(client):
    assert client.get("/events/test:nope").status_code == 404


@pytest.mark.parametrize("query", [
    "state=ZZ", "hazard_type=tornado", "min_severity=9", "hours=0", "hours=9999",
    "limit=0", "limit=100000", "cursor=garbage",
])
def test_bad_requests_are_refused_with_422(client, query):
    assert client.get(f"/events?{query}").status_code == 422


def test_zero_byte_in_an_id_is_refused_not_a_crash(client):
    assert client.get("/events/test%00").status_code == 422


def add_cluster(connection, region, closes_in_hours):
    return connection.execute(
        """
        INSERT INTO cluster_alerts (
            center_latitude, center_longitude, region, first_event_time, last_event_time,
            closes_at, event_count, hazard_types, max_severity
        ) VALUES (36, -120, %s, now(), now(), now() + make_interval(hours => %s),
                  3, '{earthquake,wildfire}', 4)
        RETURNING cluster_id
        """,
        (region, closes_in_hours),
    ).fetchone()["cluster_id"]


def test_only_open_clusters_are_active(client, connection):
    open_id = add_cluster(connection, "CA", closes_in_hours=2)
    closed_id = add_cluster(connection, "CA", closes_in_hours=-2)
    answer = client.get("/clusters/active").json()
    found = [cluster["cluster_id"] for cluster in answer["clusters"]]
    assert open_id in found and closed_id not in found
    assert answer["count"] == len(found)


def test_region_activity_can_be_limited_to_one_state(client, connection):
    add_event(connection, "test:activity", region="GU")
    regions = client.get("/regions/activity", params={"state": "GU"}).json()["regions"]
    assert {row["region"] for row in regions} == {"GU"}
    quakes = [row for row in regions if row["hazard_type"] == "earthquake"]
    assert quakes[0]["events_24h"] >= 1


def test_the_real_pool_refuses_to_write(connection):
    # "connection" is only here to skip this test when Postgres is not running
    pool = make_pool()
    pool.open()
    try:
        with pool.connection() as api_connection:
            with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
                api_connection.execute("DELETE FROM hazard_events")
    finally:
        pool.close()
