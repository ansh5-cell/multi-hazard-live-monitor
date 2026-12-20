"""Tests for the earthquake normalizer, using real features saved from the USGS feed."""

import copy
import json
from pathlib import Path

import pytest

from processor.earthquakes import (
    apply_pager_alert,
    normalize_earthquake,
    severity_from_magnitude,
)
from processor.errors import InvalidEvent, SkipEvent

FIXTURE = Path(__file__).parent / "fixtures" / "usgs_sample_features.json"


def load_features():
    return json.loads(FIXTURE.read_text())["features"]


def wrap(feature):
    """Put a feature in the same envelope the poller uses."""
    return {"source": "usgs", "fetched_at": "2026-12-20T09:41:00+00:00", "payload": feature}


def alaska_feature():
    # First feature in the fixture: M 3.5, 70 km SSW of Kaktovik, Alaska
    return copy.deepcopy(load_features()[0])


# --- severity -------------------------------------------------------------


@pytest.mark.parametrize(
    "magnitude, expected",
    [
        (0.15, 1),
        (2.49, 1),
        (2.5, 2),  # boundaries belong to the higher band
        (3.99, 2),
        (4.0, 3),
        (5.0, 4),
        (5.99, 4),
        (6.0, 5),
        (8.1, 5),
    ],
)
def test_severity_from_magnitude(magnitude, expected):
    assert severity_from_magnitude(magnitude) == expected


def test_orange_alert_raises_severity_to_at_least_4():
    assert apply_pager_alert(2, "orange") == 4
    assert apply_pager_alert(5, "orange") == 5  # never lowers


def test_red_alert_always_means_5():
    assert apply_pager_alert(1, "red") == 5


def test_green_yellow_and_missing_alerts_do_not_change_severity():
    assert apply_pager_alert(3, "green") == 3
    assert apply_pager_alert(3, "yellow") == 3
    assert apply_pager_alert(3, None) == 3


# --- normalization --------------------------------------------------------


def test_normalizes_a_real_usgs_feature():
    event = normalize_earthquake(wrap(alaska_feature()))
    assert event["event_id"] == "usgs:aka2026zcsyjg"
    assert event["source"] == "usgs"
    assert event["hazard_type"] == "earthquake"
    assert event["severity"] == 2  # M 3.5
    assert event["title"] == "M 3.5 - 70 km SSW of Kaktovik, Alaska"
    assert event["status"] == "active"
    assert event["ingested_at"] == "2026-12-20T09:41:00+00:00"


def test_longitude_and_latitude_are_not_swapped():
    # GeoJSON is [longitude, latitude]. Kaktovik, Alaska is about 70 N, 144 W.
    event = normalize_earthquake(wrap(alaska_feature()))
    assert event["latitude"] == 69.537
    assert event["longitude"] == -144.214


def test_epoch_milliseconds_become_utc_iso_timestamps():
    feature = alaska_feature()
    feature["properties"]["time"] = 0  # 1970-01-01 00:00:00 UTC
    event = normalize_earthquake(wrap(feature))
    assert event["event_time"] == "1970-01-01T00:00:00+00:00"


def test_raw_payload_is_kept_unchanged():
    feature = alaska_feature()
    event = normalize_earthquake(wrap(feature))
    assert event["raw_payload"] == feature


def test_deleted_events_become_cancelled():
    feature = alaska_feature()
    feature["properties"]["status"] = "deleted"
    assert normalize_earthquake(wrap(feature))["status"] == "cancelled"


def test_quarry_blasts_are_skipped():
    feature = alaska_feature()
    feature["properties"]["type"] = "quarry blast"
    with pytest.raises(SkipEvent):
        normalize_earthquake(wrap(feature))


def test_missing_magnitude_is_invalid():
    feature = alaska_feature()
    feature["properties"]["mag"] = None
    with pytest.raises(InvalidEvent, match="mag"):
        normalize_earthquake(wrap(feature))


def test_missing_coordinates_are_invalid():
    feature = alaska_feature()
    feature["geometry"] = None
    with pytest.raises(InvalidEvent, match="geometry"):
        normalize_earthquake(wrap(feature))
