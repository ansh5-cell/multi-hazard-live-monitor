"""Tests for cluster detection: the pure math first, then the database steps.

The database tests need the Postgres container (skipped otherwise). They use
made-up events in the Gulf of Guinea (latitude 5, longitude 5), far from any
real data, and roll everything back at the end.
"""

from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from common.config import postgres_connection_string
from processor.clusters import (
    ClusterSettings,
    active_period,
    haversine_km,
    handle_event,
    is_close,
    meets_cluster_rule,
    search_box,
    time_gap,
)
from processor.warehouse import apply_schema

SETTINGS = ClusterSettings(radius_km=50, window_hours=6, min_events=3, min_hazard_types=2, min_severity=2)
NOON = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)


def make_event(event_id, hazard_type="wildfire", latitude=5.0, longitude=5.0,
               hours_after_noon=0.0, ends_hours_after_noon=None, status="active", severity=2):
    event_time = NOON + timedelta(hours=hours_after_noon)
    ends_at = None
    if ends_hours_after_noon is not None:
        ends_at = NOON + timedelta(hours=ends_hours_after_noon)
    source = {"wildfire": "firms", "earthquake": "usgs", "weather_alert": "nws"}[hazard_type]
    return {
        "event_id": f"test:{event_id}",
        "source": source,
        "hazard_type": hazard_type,
        "severity": severity,
        "latitude": latitude,
        "longitude": longitude,
        "event_time": event_time.isoformat(),
        "updated_at": event_time.isoformat(),
        "ends_at": ends_at.isoformat() if ends_at else None,
        "status": status,
    }


# --- pure math ------------------------------------------------------------------


def test_haversine_known_distance():
    # Chicago to Champaign is about 200 km
    distance = haversine_km(41.8781, -87.6298, 40.1164, -88.2434)
    assert 195 < distance < 205


def test_haversine_same_point_is_zero():
    assert haversine_km(40, -88, 40, -88) == 0


def test_search_box_contains_points_at_the_radius():
    min_lat, max_lat, min_lon, max_lon = search_box(60, -150, 50)
    # 50 km north and 50 km east of the center must be inside the box
    assert max_lat > 60 + 0.44
    assert max_lon > -150 + 0.89  # longitude degrees are shorter at latitude 60


def test_an_alert_is_active_until_it_ends():
    alert = make_event("a", "weather_alert", ends_hours_after_noon=24)
    start, end = active_period(alert)
    assert end - start == timedelta(hours=24)


def test_time_gap_is_zero_when_periods_overlap():
    assert time_gap((NOON, NOON + timedelta(hours=5)), (NOON + timedelta(hours=2), NOON)) == timedelta(0)


def test_close_in_space_and_time():
    assert is_close(make_event("1"), make_event("2", latitude=5.3, hours_after_noon=5), SETTINGS)


def test_too_far_away():
    # 0.6 degrees of latitude is about 67 km
    assert not is_close(make_event("1"), make_event("2", latitude=5.6), SETTINGS)


def test_too_far_apart_in_time():
    assert not is_close(make_event("1"), make_event("2", hours_after_noon=7), SETTINGS)


def test_a_long_alert_is_close_to_a_fire_late_in_its_period():
    # Alert issued at noon, in effect for 24 hours; fire detected 20 hours later
    alert = make_event("a", "weather_alert", ends_hours_after_noon=24)
    fire = make_event("f", hours_after_noon=20)
    assert is_close(alert, fire, SETTINGS)


def test_rule_needs_two_hazard_types():
    fires_only = [make_event(str(n)) for n in range(10)]
    assert not meets_cluster_rule(fires_only, SETTINGS)


def test_rule_needs_three_events():
    two = [make_event("f"), make_event("a", "weather_alert")]
    assert not meets_cluster_rule(two, SETTINGS)
    three = two + [make_event("f2")]
    assert meets_cluster_rule(three, SETTINGS)


# --- database steps -------------------------------------------------------------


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


def store(conn, event):
    """Put an event into hazard_events, as the processor would."""
    conn.execute(
        """
        INSERT INTO hazard_events (
            event_id, source, hazard_type, severity, title, latitude, longitude,
            event_time, updated_at, ingested_at, ends_at, status, region, raw_payload
        ) VALUES (%s, %s, %s, %s, 'test', %s, %s, %s, %s, now(), %s, %s, 'Outside US', '{}')
        ON CONFLICT (event_id) DO UPDATE SET status = EXCLUDED.status, severity = EXCLUDED.severity
        """,
        (
            event["event_id"], event["source"], event["hazard_type"], event["severity"],
            event["latitude"], event["longitude"], event["event_time"], event["updated_at"],
            event["ends_at"], event["status"],
        ),
    )


def arrive(conn, event):
    """Store an event, then let the cluster detector see it."""
    store(conn, event)
    return handle_event(conn, event, SETTINGS)


def cluster_row(conn, cluster_id):
    return conn.execute(
        "SELECT event_count, hazard_types, max_severity FROM cluster_alerts WHERE cluster_id = %s",
        (cluster_id,),
    ).fetchone()


def test_fires_alone_never_make_a_cluster(connection):
    for n in range(5):
        assert arrive(connection, make_event(f"fire{n}", hours_after_noon=n * 0.1))[0] == "none"


def test_two_fires_and_a_wind_warning_make_a_cluster(connection):
    arrive(connection, make_event("fire1"))
    arrive(connection, make_event("fire2", latitude=5.1, hours_after_noon=1))
    what, cluster_id = arrive(
        connection, make_event("wind", "weather_alert", hours_after_noon=2, ends_hours_after_noon=12, severity=3)
    )
    assert what == "new_cluster"
    assert cluster_row(connection, cluster_id) == (3, ["weather_alert", "wildfire"], 3)


def test_a_new_nearby_event_joins_instead_of_starting_another(connection):
    arrive(connection, make_event("fire1"))
    arrive(connection, make_event("fire2"))
    _, cluster_id = arrive(connection, make_event("wind", "weather_alert", ends_hours_after_noon=12))
    what, joined_id = arrive(connection, make_event("fire3", latitude=5.2, hours_after_noon=3))
    assert (what, joined_id) == ("joined", cluster_id)
    assert cluster_row(connection, cluster_id)[0] == 4
    total = connection.execute(
        "SELECT count(*) FROM cluster_alerts WHERE center_latitude BETWEEN 4 AND 6 AND center_longitude BETWEEN 4 AND 6"
    ).fetchone()[0]
    assert total == 1


def test_a_far_away_event_does_not_join(connection):
    arrive(connection, make_event("fire1"))
    arrive(connection, make_event("fire2"))
    arrive(connection, make_event("wind", "weather_alert", ends_hours_after_noon=12))
    assert arrive(connection, make_event("fire_far", latitude=6.5))[0] == "none"


def test_reading_the_same_message_twice_changes_nothing(connection):
    arrive(connection, make_event("fire1"))
    arrive(connection, make_event("fire2"))
    wind = make_event("wind", "weather_alert", ends_hours_after_noon=12)
    _, cluster_id = arrive(connection, wind)
    before = cluster_row(connection, cluster_id)
    what, _ = arrive(connection, wind)  # a replay after a crash
    assert what == "refreshed"
    assert cluster_row(connection, cluster_id) == before


def test_a_cancelled_member_is_no_longer_counted(connection):
    arrive(connection, make_event("fire1"))
    arrive(connection, make_event("fire2"))
    _, cluster_id = arrive(connection, make_event("wind", "weather_alert", ends_hours_after_noon=12))
    arrive(connection, make_event("fire3"))
    arrive(connection, make_event("wind", "weather_alert", ends_hours_after_noon=12, status="cancelled"))
    assert cluster_row(connection, cluster_id)[:2] == (3, ["wildfire"])


def test_a_late_event_joins_by_its_own_time(connection):
    # Fires and alert at noon. A fire seen at 3 PM arrives (late) after them:
    # it is judged by when it happened, so it still joins.
    arrive(connection, make_event("fire1"))
    arrive(connection, make_event("fire2"))
    _, cluster_id = arrive(connection, make_event("quake", "earthquake"))
    late_fire = make_event("late_fire", hours_after_noon=3)
    assert arrive(connection, late_fire) == ("joined", cluster_id)


def test_an_earlier_event_near_the_center_is_included(connection):
    # fire_west is 45 km west of the alert but within 50 km of where the
    # cluster's center ends up, so the sweep around the center picks it up.
    arrive(connection, make_event("fire_west", longitude=4.7))
    arrive(connection, make_event("fire1", longitude=4.9))
    arrive(connection, make_event("fire2", longitude=5.1))
    arrive(connection, make_event("fire_east", longitude=5.3))
    what, cluster_id = arrive(connection, make_event("wind", "weather_alert", longitude=5.25, ends_hours_after_noon=12))
    assert what == "new_cluster"
    members = {
        row[0] for row in connection.execute(
            "SELECT event_id FROM cluster_members WHERE cluster_id = %s", (cluster_id,)
        )
    }
    assert "test:fire_west" in members


def test_weak_events_do_not_count(connection):
    # Two fires and a tiny quake nobody felt (severity 1): not a cluster
    arrive(connection, make_event("fire1"))
    arrive(connection, make_event("fire2"))
    assert arrive(connection, make_event("tiny_quake", "earthquake", severity=1))[0] == "none"
    # ...but a felt quake (severity 2) is
    assert arrive(connection, make_event("felt_quake", "earthquake", severity=2))[0] == "new_cluster"


def test_weak_neighbors_are_not_members(connection):
    arrive(connection, make_event("weak_fire", severity=1))
    arrive(connection, make_event("fire1"))
    arrive(connection, make_event("fire2"))
    _, cluster_id = arrive(connection, make_event("quake", "earthquake"))
    assert cluster_row(connection, cluster_id)[0] == 3
