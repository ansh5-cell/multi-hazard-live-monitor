"""Tests for the FIRMS wildfire poller helpers and normalizer, using real rows."""

import copy
import json
from pathlib import Path

import pytest

from common.firms import acquisition_time_iso, detection_id, padded_time
from processor.errors import InvalidEvent, SkipEvent
from processor.wildfires import is_low_confidence, normalize_wildfire, severity_from_frp
from producers.firms_poller import parse_csv
from producers.polling import hide_secrets

FIXTURES = Path(__file__).parent / "fixtures"
ROWS = json.loads((FIXTURES / "firms_sample_rows.json").read_text())["rows"]


def row(name):
    return copy.deepcopy(ROWS[name])


def wrap(csv_row):
    """Shape a CSV row the way the poller publishes it."""
    payload = {"id": detection_id(csv_row), "properties": csv_row}
    return {"source": "firms", "fetched_at": "2026-12-22T00:30:00+00:00", "payload": payload}


# --- time handling -----------------------------------------------------------


@pytest.mark.parametrize(
    "acq_time, expected", [("624", "0624"), ("2", "0002"), ("1741", "1741"), ("0", "0000")]
)
def test_acquisition_times_are_padded_to_four_digits(acq_time, expected):
    assert padded_time(acq_time) == expected


def test_a_pass_just_after_midnight_is_not_read_as_2am():
    # Real MODIS row with acq_time "2" means 00:02 UTC, not 02:00
    assert acquisition_time_iso(row("modis_after_midnight")).endswith("T00:02:00+00:00")


# --- ids and dedup -------------------------------------------------------------


def test_detection_id_uses_satellite_time_and_exact_coordinates():
    assert detection_id(row("viirs_nominal")) == "N21:2026-12-21T06:24:46.48893:-81.03344"


def test_same_detection_in_two_downloads_gets_the_same_event_id():
    first = normalize_wildfire(wrap(row("viirs_high")))
    second = normalize_wildfire(wrap(row("viirs_high")))
    assert first["event_id"] == second["event_id"]


def test_parse_csv_builds_records_with_ids():
    records = parse_csv((FIXTURES / "firms_sample.csv").read_text())
    assert len(records) == 3
    assert records[0]["id"] == "N21:2026-12-21T06:24:46.48893:-81.03344"
    assert records[0]["properties"]["frp"] == "2.96"


def test_parse_csv_rejects_firms_error_messages():
    with pytest.raises(ValueError, match="Invalid MAP_KEY"):
        parse_csv("Invalid MAP_KEY.")


def test_api_key_never_appears_in_logged_errors():
    message = "Max retries exceeded with url: /api/area/csv/abc123secret/VIIRS/world/1"
    assert "abc123secret" not in hide_secrets(message, ["abc123secret"])


# --- severity and confidence ---------------------------------------------------


@pytest.mark.parametrize(
    "frp, expected",
    [(0.25, 1), (4.99, 1), (5, 2), (19.9, 2), (20, 3), (49.9, 3), (50, 4), (99.9, 4), (100, 5), (184, 5)],
)
def test_severity_from_frp(frp, expected):
    assert severity_from_frp(frp) == expected


def test_low_confidence_viirs_detections_are_skipped():
    with pytest.raises(SkipEvent):
        normalize_wildfire(wrap(row("viirs_low")))


@pytest.mark.parametrize("confidence, low", [("l", True), ("n", False), ("h", False), ("29", True), ("30", False), ("76", False)])
def test_confidence_letters_and_modis_numbers(confidence, low):
    assert is_low_confidence(confidence) is low


# --- normalization -------------------------------------------------------------


def test_normalizes_a_real_viirs_detection():
    event = normalize_wildfire(wrap(row("viirs_high")))
    assert event["source"] == "firms"
    assert event["hazard_type"] == "wildfire"
    assert event["severity"] == 4  # 83.27 MW
    assert event["event_time"] == event["updated_at"]
    assert event["status"] == "active"
    assert event["ends_at"] is None
    assert event["title"] == "Fire detection, 83.27 MW (VIIRS N21)"


def test_modis_rows_work_too():
    event = normalize_wildfire(wrap(row("modis_after_midnight")))
    assert event["severity"] == 3  # 32.27 MW
    assert event["latitude"] == 43.75023


def test_non_numeric_latitude_is_invalid():
    bad = row("viirs_nominal")
    bad["latitude"] = "north"
    with pytest.raises(InvalidEvent, match="latitude"):
        normalize_wildfire(wrap(bad))


def test_missing_frp_is_invalid():
    bad = row("viirs_nominal")
    bad["frp"] = ""
    with pytest.raises(InvalidEvent, match="frp"):
        normalize_wildfire(wrap(bad))
