"""Tests for region tagging.

They need the Census boundary file in reference_data/ (see the README). It is
not committed to git, so if it is missing these tests are skipped.
"""

import copy
import json
from pathlib import Path

import pytest

from common.config import STATE_BOUNDARY_FILE
from processor.regions import MARINE, OUTSIDE_US, RegionTagger, is_marine_alert

NWS_ALERTS = json.loads(
    (Path(__file__).parent / "fixtures" / "nws_sample_alerts.json").read_text()
)


@pytest.fixture(scope="module")
def tagger():
    if not Path(STATE_BOUNDARY_FILE).exists():
        pytest.skip(f"{STATE_BOUNDARY_FILE} not downloaded")
    return RegionTagger(STATE_BOUNDARY_FILE)


def event(latitude, longitude, source="usgs", raw_payload=None):
    return {
        "source": source,
        "latitude": latitude,
        "longitude": longitude,
        "raw_payload": raw_payload or {},
    }


@pytest.mark.parametrize(
    "place, latitude, longitude, expected",
    [
        ("Champaign, Illinois", 40.1164, -88.2434, "IL"),
        ("real quake near Kaktovik, Alaska", 69.537, -144.214, "AK"),
        ("Phoenix, Arizona", 33.4484, -112.0740, "AZ"),
        ("Honolulu, Hawaii", 21.3069, -157.8583, "HI"),
        ("San Juan, Puerto Rico", 18.4655, -66.1057, "PR"),
        ("Washington, DC", 38.8977, -77.0365, "DC"),
        ("Adak, far western Aleutians", 51.88, -176.66, "AK"),
    ],
)
def test_points_inside_states(tagger, place, latitude, longitude, expected):
    assert tagger.region_for_event(event(latitude, longitude)) == expected, place


@pytest.mark.parametrize(
    "place, latitude, longitude",
    [
        ("real fire detection in Ontario, Canada", 46.48893, -81.03344),
        ("Mexico City", 19.4326, -99.1332),
        ("open Pacific Ocean", 30.0, -140.0),
    ],
)
def test_points_outside_the_us(tagger, place, latitude, longitude):
    assert tagger.region_for_event(event(latitude, longitude)) == OUTSIDE_US, place


def test_nws_marine_alert_is_tagged_marine(tagger):
    # Real Small Craft Advisory for the tidal Potomac (zone ANZ535). Its center
    # is on the river between MD and VA, but it is a marine alert.
    alert = NWS_ALERTS["alert_new"]
    assert tagger.region_for_event(event(38.7, -77.05, "nws", alert)) == MARINE


def test_nws_land_alert_uses_its_point(tagger):
    alert = NWS_ALERTS["alert_with_polygon"]  # Flood Advisory, Rio Arriba, NM
    assert tagger.region_for_event(event(36.5, -106.7, "nws", alert)) == "NM"


def test_marine_check_needs_every_zone_to_be_marine():
    alert = copy.deepcopy(NWS_ALERTS["alert_new"])
    assert is_marine_alert(alert)
    alert["properties"]["geocode"]["UGC"].append("MDZ014")  # a land zone
    assert not is_marine_alert(alert)
