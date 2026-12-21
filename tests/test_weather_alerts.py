"""Tests for the NWS weather alert normalizer, using real alerts saved from the API.

The two database lookups are replaced with tiny fake functions, so these tests
need no database and no network.
"""

import copy
import json
from pathlib import Path

import pytest

from processor.errors import InvalidEvent, SkipEvent
from processor.weather_alerts import normalize_weather_alert
from producers.nws_poller import partition_key

FIXTURES = json.loads((Path(__file__).parent / "fixtures" / "nws_sample_alerts.json").read_text())


def alert(name):
    return copy.deepcopy(FIXTURES[name])


def wrap(feature):
    return {"source": "nws", "fetched_at": "2026-12-21T01:00:00+00:00", "payload": feature}


def no_known_chain(alert_ids):
    return None


def zones_at_fixed_point(zone_urls):
    return [(38.8, -77.0)]


def no_zones_found(zone_urls):
    return []


def normalize(feature, find_chain=no_known_chain, locate_zones=zones_at_fixed_point):
    return normalize_weather_alert(wrap(feature), find_chain, locate_zones)


# --- identity and update chains -------------------------------------------


def test_new_alert_starts_its_own_event():
    feature = alert("alert_new")
    event = normalize(feature)
    assert event["event_id"] == f"nws:{feature['properties']['id']}"
    assert event["event_time"] == feature["properties"]["sent"]
    assert event["status"] == "active"


def test_update_joins_the_event_of_the_alert_it_references():
    feature = alert("alert_update")
    referenced = feature["properties"]["references"][0]["identifier"]

    def known_chain(alert_ids):
        assert referenced in alert_ids  # the normalizer asked about the right id
        return ("nws:original-alert", "2026-12-20T08:00:00+00:00")

    event = normalize(feature, find_chain=known_chain)
    assert event["event_id"] == "nws:original-alert"
    # event_time stays at the FIRST alert of the chain...
    assert event["event_time"] == "2026-12-20T08:00:00+00:00"
    # ...while updated_at is this update's send time, so it counts as newer
    assert event["updated_at"] == feature["properties"]["sent"]


def test_update_whose_original_we_never_saw_starts_a_new_event():
    feature = alert("alert_update")
    event = normalize(feature)
    assert event["event_id"] == f"nws:{feature['properties']['id']}"


# --- cancellations ---------------------------------------------------------


def test_cancel_message_marks_event_cancelled():
    feature = alert("alert_update")
    feature["properties"]["messageType"] = "Cancel"
    assert normalize(feature)["status"] == "cancelled"


@pytest.mark.parametrize("action", ["CAN", "EXP", "UPG"])
def test_ending_vtec_actions_mark_event_cancelled(action):
    feature = alert("alert_update")
    feature["properties"]["parameters"]["VTEC"] = [
        f"/O.{action}.PAFC.WW.Y.0082.261221T0900Z-261221T2000Z/"
    ]
    assert normalize(feature)["status"] == "cancelled"


def test_continuing_alert_stays_active():
    # The real update fixture has VTEC action CON (continues)
    assert normalize(alert("alert_update"))["status"] == "active"


# --- location ---------------------------------------------------------------


def test_alert_without_geometry_uses_zone_centers():
    event = normalize(alert("alert_new"), locate_zones=zones_at_fixed_point)
    assert (event["latitude"], event["longitude"]) == (38.8, -77.0)


def test_alert_with_polygon_uses_polygon_center():
    feature = alert("alert_with_polygon")
    event = normalize(feature, locate_zones=no_zones_found)
    # Rio Arriba County, New Mexico: roughly 36 N, 106 W
    assert 35 < event["latitude"] < 38
    assert -108 < event["longitude"] < -104


def test_alert_with_no_location_at_all_is_invalid():
    with pytest.raises(InvalidEvent, match="zones"):
        normalize(alert("alert_new"), locate_zones=no_zones_found)


# --- other fields -----------------------------------------------------------


@pytest.mark.parametrize(
    "nws_word, expected",
    [("Extreme", 5), ("Severe", 4), ("Moderate", 3), ("Minor", 2), ("Unknown", 1)],
)
def test_severity_mapping(nws_word, expected):
    feature = alert("alert_new")
    feature["properties"]["severity"] = nws_word
    assert normalize(feature)["severity"] == expected


def test_ends_at_falls_back_to_expires():
    feature = alert("alert_new")
    feature["properties"]["ends"] = None
    assert normalize(feature)["ends_at"] == feature["properties"]["expires"]


def test_test_messages_are_skipped():
    with pytest.raises(SkipEvent):
        normalize(alert("alert_test"))


def test_title_combines_event_and_area():
    event = normalize(alert("alert_new"))
    assert event["title"].startswith("Small Craft Advisory - ")


# --- poller partition key ---------------------------------------------------


def test_alerts_of_the_same_vtec_event_share_a_kafka_key():
    original = alert("alert_update")
    update = copy.deepcopy(original)
    update["id"] = "a-different-alert-id"
    assert partition_key(original) == partition_key(update) == "PAFC.WW.Y.0082"


def test_alerts_without_vtec_are_keyed_by_id():
    feature = alert("alert_test")
    assert partition_key(feature) == feature["id"]
