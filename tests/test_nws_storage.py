"""Database tests for NWS zone caching and alert chains.

Need the Postgres container (docker compose up -d); skipped otherwise. Each test
is rolled back at the end, so nothing is left behind.
"""

import json
from pathlib import Path

import psycopg
import pytest

from common.config import postgres_connection_string
from processor.nws_lineage import find_chain, record_alert
from processor.nws_zones import locate_zone, locate_zones
from processor.warehouse import apply_schema

FIXTURES = Path(__file__).parent / "fixtures"
LAND_ZONE = json.loads((FIXTURES / "nws_zone_land.json").read_text())  # AZZ537, Phoenix area
MARINE_ZONE = json.loads((FIXTURES / "nws_zone_marine.json").read_text())  # PZZ110, WA coast
FAKE_URL = "https://api.weather.gov/zones/forecast/"


@pytest.fixture
def connection():
    try:
        conn = psycopg.connect(postgres_connection_string(), connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("Postgres is not running (start it with: docker compose up -d)")
    apply_schema(conn)
    conn.execute("DELETE FROM nws_zones WHERE zone_id IN ('AZZ537', 'PZZ110', 'XXZ999')")
    yield conn
    conn.rollback()
    conn.close()


class FakeNws:
    """Stands in for the NWS API and counts how often it was called."""

    def __init__(self):
        self.calls = 0

    def fetch(self, zone_url):
        self.calls += 1
        zone_id = zone_url.rsplit("/", 1)[-1]
        return {"AZZ537": LAND_ZONE, "PZZ110": MARINE_ZONE}.get(zone_id)


def test_zone_center_is_inside_the_zone(connection):
    latitude, longitude = locate_zone(connection, FAKE_URL + "AZZ537", FakeNws().fetch)
    # Northwest Valley, Phoenix area: about 33.6 N, 112.3 W
    assert 33 < latitude < 34.5
    assert -113 < longitude < -111.5


def test_each_zone_is_fetched_only_once(connection):
    nws = FakeNws()
    locate_zone(connection, FAKE_URL + "AZZ537", nws.fetch)
    locate_zone(connection, FAKE_URL + "AZZ537", nws.fetch)
    assert nws.calls == 1  # second time came from the nws_zones cache


def test_marine_zone_is_located_and_has_no_state(connection):
    nws = FakeNws()
    assert locate_zone(connection, FAKE_URL + "PZZ110", nws.fetch) is not None
    state = connection.execute("SELECT state FROM nws_zones WHERE zone_id = 'PZZ110'").fetchone()[0]
    assert state is None


def test_unknown_zones_are_skipped_and_remembered(connection):
    nws = FakeNws()
    points = locate_zones(connection, [FAKE_URL + "XXZ999", FAKE_URL + "AZZ537"], nws.fetch)
    assert len(points) == 1
    locate_zones(connection, [FAKE_URL + "XXZ999"], nws.fetch)
    assert nws.calls == 2  # the unknown zone was not fetched a second time


def test_alert_chain_is_followed_through_several_updates(connection):
    record_alert(connection, "test-alert-A", "nws:test-alert-A", "2026-12-20T08:00:00+00:00")
    # B updates A, C updates B: both must resolve to A's event
    chain = find_chain(connection, ["test-alert-A"])
    record_alert(connection, "test-alert-B", chain[0], chain[1])
    event_id, first_sent = find_chain(connection, ["test-alert-B"])
    assert event_id == "nws:test-alert-A"
    assert first_sent.startswith("2026-12-20T08:00:00")


def test_unknown_references_mean_no_chain(connection):
    assert find_chain(connection, ["never-seen-alert"]) is None
    assert find_chain(connection, []) is None
