"""Tests for the metrics each service reports.

Metrics live in memory and are shared by every test in the run, so the tests
compare "after" with "before" instead of expecting exact totals.
"""

import time

import requests
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from api.main import app
from processor.main import OUTCOMES, SOURCE_FOR_TOPIC, start_counters_at_zero
from producers.polling import PollFailed, poll_and_measure, publish


def value(name, **labels):
    """The current value of a metric, or 0 if it has never been set."""
    return REGISTRY.get_sample_value(name, labels) or 0


# --- pollers -------------------------------------------------------------------


def test_a_good_poll_is_counted_and_timestamped():
    before = value("hazard_polls_total", source="test-good", result="success")
    result = poll_and_measure("test-good", None, lambda producer, seen: {"a": 2}, {"a": 1})
    assert result == {"a": 2}
    assert value("hazard_polls_total", source="test-good", result="success") == before + 1
    age = time.time() - value("hazard_last_success_timestamp_seconds", task="test-good")
    assert age < 5


def check_failure_is_counted(name, error):
    def broken_poll(producer, last_seen_versions):
        raise error

    result = poll_and_measure(name, None, broken_poll, {"a": 1})
    # The old memory is kept, so nothing is lost and everything is retried
    assert result == {"a": 1}
    assert value("hazard_polls_total", source=name, result="failure") == 1
    assert value("hazard_polls_total", source=name, result="success") == 0
    # "Last success" must not move when a poll fails
    assert value("hazard_last_success_timestamp_seconds", task=name) == 0


def test_a_network_error_is_a_failed_poll():
    check_failure_is_counted("test-network", requests.ConnectionError("no internet"))


def test_a_refused_poll_is_a_failed_poll():
    check_failure_is_counted("test-refused", PollFailed("bad answer"))


def test_secrets_never_reach_the_log(capsys):
    def broken_poll(producer, last_seen_versions):
        raise requests.ConnectionError("GET https://example.com/key123/data failed")

    poll_and_measure("test-secret", None, broken_poll, {}, secrets_to_hide=["key123"])
    printed = capsys.readouterr().out
    assert "key123" not in printed and "***" in printed


class FakeProducer:
    def __init__(self, undelivered):
        self.undelivered = undelivered

    def produce(self, **message):
        pass

    def flush(self, timeout):
        return self.undelivered


def test_only_delivered_records_count_as_published():
    features = [{"id": "a"}, {"id": "b"}]
    publish(FakeProducer(undelivered=1), "topic", "test-publish", features)
    assert value("hazard_records_published_total", source="test-publish") == 0
    publish(FakeProducer(undelivered=0), "topic", "test-publish", features)
    assert value("hazard_records_published_total", source="test-publish") == 2


# --- processor -----------------------------------------------------------------


def test_every_outcome_is_visible_before_it_first_happens():
    start_counters_at_zero()
    for source in SOURCE_FOR_TOPIC.values():
        for outcome in OUTCOMES:
            labels = {"source": source, "outcome": outcome}
            assert REGISTRY.get_sample_value("hazard_messages_processed_total", labels) is not None


# --- API -----------------------------------------------------------------------


def test_api_groups_requests_by_pattern_not_by_address():
    class PoolThatMustNotBeUsed:
        def connection(self):
            raise RuntimeError("bug")

    app.state.pool = PoolThatMustNotBeUsed()
    client = TestClient(app, raise_server_exceptions=False)
    labels = {"endpoint": "/events/{event_id}", "status": "500"}
    before = value("hazard_api_requests_total", **labels)
    client.get("/events/usgs:one")
    client.get("/events/usgs:two")
    # Two different events, one label. Crashes in our code are counted too.
    assert value("hazard_api_requests_total", **labels) == before + 2


def test_made_up_addresses_share_one_label():
    client = TestClient(app)
    before = value("hazard_api_requests_total", endpoint="unknown", status="404")
    client.get("/nothing-here")
    client.get("/wp-admin")
    assert value("hazard_api_requests_total", endpoint="unknown", status="404") == before + 2
