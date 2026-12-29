"""Tests for the alert drill's logic (no Docker or Prometheus needed)."""

import re
import time
from pathlib import Path

from tools import alert_drill
from tools.alert_drill import (
    EXPECTED_ALERTS,
    LIMITS,
    build_report,
    evaluate,
    firing_alerts,
    missing_rules,
    wait_for,
)

GOOD_TIMES = {name: 10 for name in LIMITS}
RULES = (Path(__file__).resolve().parent.parent / "monitoring" / "alerts.yml").read_text()


def alert(name, state="firing", **labels):
    return {"state": state, "labels": {"alertname": name, **labels}}


def test_only_firing_alerts_about_the_processor_count():
    answer = {"data": {"alerts": [
        alert("ServiceDown", instance="processor:9100"),
        # Not firing yet
        alert("ConsumerLagHigh", state="pending", redpanda_group="hazard-processor"),
        # Another service's problem must not be mistaken for ours
        alert("ConsumerLagHigh", redpanda_group="cluster-detector"),
        alert("TaskStalled", task="nws"),
    ]}}
    assert firing_alerts(answer) == {"ServiceDown"}


def test_rules_that_were_never_loaded_are_noticed():
    # Happened for real: Prometheus kept running with its old settings, so it had
    # no rules at all, and the page calmly said "no alerts"
    assert missing_rules({"data": {"groups": []}}) == EXPECTED_ALERTS
    loaded = {"data": {"groups": [{"rules": [{"name": name} for name in EXPECTED_ALERTS]}]}}
    assert missing_rules(loaded) == []


def test_the_drill_waits_for_alerts_that_really_exist():
    defined = set(re.findall(r"- alert: (\w+)", RULES))
    assert set(EXPECTED_ALERTS) <= defined


def test_all_steps_in_time_and_nothing_lost_is_a_pass():
    report, passed = build_report("t1", evaluate(GOOD_TIMES, stored=alert_drill.TEST_EVENT_COUNT))
    assert passed and "**PASS**" in report


def test_an_alert_that_never_fires_is_a_fail():
    times = dict(GOOD_TIMES, **{"ServiceDown fired": None})
    report, passed = build_report("t1", evaluate(times, stored=alert_drill.TEST_EVENT_COUNT))
    assert not passed and "never" in report


def test_a_slow_alert_is_a_fail():
    times = dict(GOOD_TIMES, **{"ServiceDown fired": LIMITS["ServiceDown fired"] + 1})
    assert not build_report("t1", evaluate(times, stored=alert_drill.TEST_EVENT_COUNT))[1]


def test_a_lost_event_is_a_fail():
    assert not build_report("t1", evaluate(GOOD_TIMES, stored=alert_drill.TEST_EVENT_COUNT - 1))[1]


def test_waiting_gives_up_and_reports_what_did_not_happen():
    times = wait_for({"happens": lambda: True, "never happens": lambda: False}, time.time(), timeout=0.5)
    assert times == {"happens": 0, "never happens": None}


def test_the_processor_is_restarted_even_if_the_drill_breaks(monkeypatch):
    commands = []
    monkeypatch.setattr(alert_drill, "docker", lambda *arguments: commands.append(arguments))

    def broken(run_id):
        raise KeyboardInterrupt  # as if someone pressed Ctrl + C

    monkeypatch.setattr(alert_drill, "send_test_events", broken)
    try:
        alert_drill.run_drill("t1")
    except KeyboardInterrupt:
        pass
    assert commands == [("stop", "processor"), ("start", "processor")]
