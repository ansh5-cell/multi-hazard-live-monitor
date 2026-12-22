"""Tests for the dashboard's query building, data shaping, and styling.

The Streamlit page itself is checked by opening it; these test the logic it uses.
"""

from datetime import datetime, timedelta, timezone

import pandas as pd
import psycopg
import pytest

from common.config import postgres_connection_string
from dashboard.queries import build_events_query, load_events, to_wide_history
from dashboard.styling import HAZARD_COLORS, color_for, describe_age, prepare_map_points, radius_for


def test_events_query_uses_parameters_not_pasted_text():
    sql, params = build_events_query(24, ["wildfire"], 3)
    # Values go in as parameters, so a strange region name can never change the SQL
    assert params["window_hours"] == 24
    assert params["hazard_types"] == ["wildfire"]
    assert params["min_severity"] == 3
    assert "wildfire" not in sql


def test_region_filter_is_only_added_when_chosen():
    sql, params = build_events_query(6, ["earthquake"], 1)
    assert "region =" not in sql and "region" not in params
    sql, params = build_events_query(6, ["earthquake"], 1, region="CA")
    assert "region = %(region)s" in sql and params["region"] == "CA"


def test_cancelled_events_are_never_shown():
    sql, _ = build_events_query(24, ["earthquake"], 1)
    assert "status <> 'cancelled'" in sql


def test_no_hazard_types_means_no_query():
    assert load_events(24, [], 1).empty


def test_every_hazard_type_has_its_own_color():
    colors = [tuple(color) for color in HAZARD_COLORS.values()]
    assert len(set(colors)) == len(colors)
    assert color_for("something new") == [120, 120, 120, 160]


def test_more_severe_events_get_bigger_dots():
    sizes = [radius_for(severity) for severity in range(1, 6)]
    assert sizes == sorted(sizes) and sizes[0] < sizes[-1]


def test_describe_age():
    now = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)
    assert describe_age(now - timedelta(seconds=20), now) == "just now"
    assert describe_age(now - timedelta(minutes=7), now) == "7 min ago"
    assert describe_age(now - timedelta(hours=5), now) == "5 h ago"
    assert describe_age(now - timedelta(days=3), now) == "3 days ago"


def test_map_points_have_text_times_and_colors():
    events = pd.DataFrame([{
        "hazard_type": "wildfire", "severity": 2, "title": "Fire", "latitude": 34.0,
        "longitude": -118.0, "region": "CA",
        "event_time": datetime(2026, 12, 21, 9, 49, tzinfo=timezone.utc),
    }])
    point = prepare_map_points(events).iloc[0]
    assert point["when"] == "Dec 21 09:49 UTC"
    assert point["color"] == HAZARD_COLORS["wildfire"]
    assert point["kind"] == "🔴 Wildfires"


def test_history_becomes_one_column_per_hazard_type():
    history = pd.DataFrame([
        {"snapshot_at": 1, "hazard_type": "wildfire", "events_last_hour": 5},
        {"snapshot_at": 1, "hazard_type": "earthquake", "events_last_hour": 2},
        {"snapshot_at": 2, "hazard_type": "wildfire", "events_last_hour": 7},
    ])
    wide = to_wide_history(history)
    assert list(wide.columns) == ["earthquake", "wildfire"]
    # A minute with no earthquakes shows 0, not a gap
    assert wide.loc[2, "earthquake"] == 0


def test_events_query_runs_against_the_real_tables():
    try:
        psycopg.connect(postgres_connection_string(), connect_timeout=3).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres is not running (start it with: docker compose up -d)")
    events = load_events(24 * 365, ["earthquake", "weather_alert", "wildfire"], 1)
    expected = {"event_id", "hazard_type", "severity", "latitude", "longitude", "event_time"}
    assert expected <= set(events.columns) or events.empty
