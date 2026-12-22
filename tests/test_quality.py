"""Tests for the data contract (processor/quality.py) and the report math."""

from datetime import datetime, timedelta, timezone

import pytest

from processor.quality import validate_event
from processor.quality_report import build_report, freshness_rows, summarize_outcomes


def good_event(**changes):
    """A valid normalized earthquake; pass keyword arguments to break one field."""
    event = {
        "event_id": "usgs:test1",
        "source": "usgs",
        "hazard_type": "earthquake",
        "severity": 2,
        "title": "M 3.1 - 10 km N of Somewhere",
        "latitude": 40.1,
        "longitude": -88.2,
        "event_time": "2026-12-20T10:00:00+00:00",
        "updated_at": "2026-12-20T10:05:00+00:00",
        "ingested_at": "2026-12-20T10:06:00+00:00",
        "ends_at": None,
        "status": "active",
        "region": "IL",
        "raw_payload": {"anything": "is fine here"},
    }
    event.update(changes)
    return event


def test_a_good_event_passes():
    assert validate_event(good_event()) == []


def test_whole_number_coordinates_are_fine():
    assert validate_event(good_event(latitude=40, longitude=-88)) == []


@pytest.mark.parametrize("region", ["CA", "PR", "Marine", "Outside US"])
def test_every_kind_of_region_passes(region):
    assert validate_event(good_event(region=region)) == []


@pytest.mark.parametrize(
    "changes, expected_problem",
    [
        ({"event_id": None}, "event_id is missing"),
        ({"title": ""}, "title must not be empty"),
        ({"source": "twitter"}, "source must be one of"),
        ({"hazard_type": "tornado"}, "hazard_type must be one of"),
        ({"status": "maybe"}, "status must be one of"),
        ({"severity": 0}, "severity must be between 1 and 5"),
        ({"severity": 6}, "severity must be between 1 and 5"),
        ({"severity": 2.5}, "severity has the wrong type"),
        ({"latitude": 95}, "latitude must be between -90 and 90"),
        ({"longitude": -200}, "longitude must be between -180 and 180"),
        ({"latitude": "north"}, "latitude is not a number"),
        ({"region": None}, "region is missing"),
        ({"region": "ZZ"}, "region must be a state code, Marine, or Outside US"),
        ({"event_time": "2026-12-20 10:00"}, "event_time must be an ISO timestamp with a timezone"),
        ({"event_time": "yesterday"}, "event_time must be an ISO timestamp with a timezone"),
        ({"event_time": "1999-01-01T00:00:00+00:00"}, "event_time must be after the year 2000"),
        ({"ingested_at": None}, "ingested_at is missing"),
        ({"updated_at": "2026-12-20T09:00:00+00:00"}, "updated_at must not be earlier than event_time"),
        ({"ends_at": "2026-12-20T09:00:00+00:00"}, "ends_at must not be earlier than event_time"),
    ],
)
def test_each_rule_catches_its_problem(changes, expected_problem):
    problems = validate_event(good_event(**changes))
    assert any(expected_problem in problem for problem in problems), problems


def test_events_from_the_future_are_rejected():
    tomorrow = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    problems = validate_event(good_event(event_time=tomorrow, updated_at=tomorrow))
    assert "event_time must not be more than 1 hour in the future" in problems


def test_an_alert_may_end_in_the_future():
    # Found during the Phase 6 replay: a warning issued now can end tomorrow
    tomorrow = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    assert validate_event(good_event(ends_at=tomorrow)) == []


def test_a_few_minutes_of_clock_difference_is_allowed():
    soon = (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat()
    assert validate_event(good_event(event_time=soon, updated_at=soon, ingested_at=soon)) == []


def test_all_problems_are_reported_together():
    problems = validate_event(good_event(latitude=95, severity=9, region="ZZ"))
    assert len(problems) == 3


def test_one_problem_per_field():
    # "not a number" already explains it; no extra "out of range" for the same field
    assert validate_event(good_event(latitude="north")) == ["latitude is not a number"]


# --- report math ---------------------------------------------------------------


def test_summary_counts_and_pass_rate():
    rows = [
        ("usgs", "inserted", 90),
        ("usgs", "unchanged", 5),
        ("usgs", "skipped", 3),
        ("usgs", "dead_letter", 5),
    ]
    usgs = summarize_outcomes(rows)["usgs"]
    assert usgs["received"] == 103
    assert usgs["stored"] == 95
    # skipped messages do not count against the pass rate: 95 / (95 + 5)
    assert usgs["pass_rate"] == 95.0


def test_summary_with_no_messages_has_no_pass_rate():
    assert summarize_outcomes([])["firms"]["pass_rate"] is None


def test_freshness_flags_a_quiet_feed():
    now = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
    last = {
        "raw.earthquakes": now - timedelta(minutes=2),
        "raw.weather_alerts": now - timedelta(hours=2),
    }
    rows = {source: status for source, _, status in freshness_rows(last, now)}
    assert rows["usgs"].startswith("✅")
    assert rows["nws"].startswith("⚠️ stale")
    assert rows["firms"].startswith("⚠️ no data")


def test_report_contains_every_section():
    now = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
    report = build_report(summarize_outcomes([]), [], freshness_rows({}, now), 24, now)
    for heading in ["Messages by source", "Top reasons", "Feed freshness"]:
        assert heading in report
