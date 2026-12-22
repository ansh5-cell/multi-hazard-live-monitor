"""Database tests: every message is logged once, and bad events never reach the warehouse.

Need the Postgres container; skipped otherwise. Each test runs in a transaction
that is rolled back, so nothing is left behind.
"""

import json

import psycopg
import pytest

from common.config import postgres_connection_string
from common.topics import HAZARDS_DEAD_LETTER, RAW_EARTHQUAKES
from processor.main import process_message
from processor.quality import record_outcome
from processor.warehouse import apply_schema

TEST_TOPIC = "test.quality"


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


def count_rows(conn, topic):
    return conn.execute("SELECT count(*) FROM quality_log WHERE topic = %s", (topic,)).fetchone()[0]


def test_a_replayed_message_is_counted_once(connection):
    record_outcome(connection, TEST_TOPIC, 0, 42, "usgs", "inserted")
    # Same topic/partition/offset again, as after a crash and restart
    record_outcome(connection, TEST_TOPIC, 0, 42, "usgs", "unchanged")
    assert count_rows(connection, TEST_TOPIC) == 1
    outcome = connection.execute(
        "SELECT outcome FROM quality_log WHERE topic = %s", (TEST_TOPIC,)
    ).fetchone()[0]
    # The first (real) outcome is the one kept
    assert outcome == "inserted"


def test_unknown_outcomes_are_refused(connection):
    with pytest.raises(psycopg.errors.CheckViolation):
        record_outcome(connection, TEST_TOPIC, 0, 1, "usgs", "lost")


# --- the processor path, with fake Kafka objects -------------------------------


class FakeMessage:
    """Looks like a confluent-kafka message, enough for process_message."""

    def __init__(self, value, offset):
        self._value = value
        self._offset = offset

    def topic(self):
        return RAW_EARTHQUAKES

    def partition(self):
        return 999  # a partition number real data never uses

    def offset(self):
        return self._offset

    def key(self):
        return b"test"

    def value(self):
        return self._value


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, value, key=None):
        self.sent.append((topic, json.loads(value)))


class FakeTagger:
    def __init__(self, region):
        self.region = region

    def region_for_event(self, event):
        return self.region


def quake_message(offset, latitude=40.1):
    feature = {
        "id": "qualitytest1",
        "properties": {
            "mag": 3.1, "place": "Somewhere", "time": 1766224800000, "updated": 1766225100000,
            "type": "earthquake", "status": "reviewed", "alert": None,
        },
        "geometry": {"coordinates": [-88.2, latitude, 5.0]},
    }
    envelope = {"source": "usgs", "fetched_at": "2026-12-20T10:06:00+00:00", "payload": feature}
    return FakeMessage(json.dumps(envelope).encode(), offset)


def test_an_event_that_breaks_the_rules_is_dead_lettered_not_stored(connection):
    producer = FakeProducer()
    # A region the contract does not allow, as if region tagging had a bug
    outcome = process_message(quake_message(offset=1), connection, producer, FakeTagger("ZZ"))

    assert outcome == "dead_letter"
    topic, dead_letter = producer.sent[0]
    assert topic == HAZARDS_DEAD_LETTER
    assert "region must be" in dead_letter["reason"]
    stored = connection.execute(
        "SELECT count(*) FROM hazard_events WHERE event_id = 'usgs:qualitytest1'"
    ).fetchone()[0]
    assert stored == 0
    reason = connection.execute(
        "SELECT reason FROM quality_log WHERE partition = 999 AND \"offset\" = 1"
    ).fetchone()[0]
    assert "region must be" in reason


def test_a_good_event_is_stored_and_logged(connection):
    producer = FakeProducer()
    outcome = process_message(quake_message(offset=2), connection, producer, FakeTagger("IL"))
    assert outcome == "inserted"
    logged = connection.execute(
        "SELECT outcome, source FROM quality_log WHERE partition = 999 AND \"offset\" = 2"
    ).fetchone()
    assert logged == ("inserted", "usgs")


def test_bad_json_is_logged_too(connection):
    producer = FakeProducer()
    outcome = process_message(FakeMessage(b"{not json", 3), connection, producer, FakeTagger("IL"))
    assert outcome == "dead_letter"
    reason = connection.execute(
        "SELECT reason FROM quality_log WHERE partition = 999 AND \"offset\" = 3"
    ).fetchone()[0]
    assert reason == "value is not valid JSON"
