"""Alert drill: stop the processor on purpose and time how long the alerts take.

Run from the project root, with everything started (docker compose up -d):

    python -m tools.alert_drill        # takes about 5 minutes

What it does:
1. Checks that the pipeline is healthy, so an old problem cannot spoil the result.
2. Stops the processor, then sends 500 marked test earthquakes that now have to wait.
3. Asks Prometheus every second which alerts are firing, and notes the times.
4. Starts the processor again and times how long everything takes to recover.
5. Counts the test events (none may be lost), deletes them, and writes
   reports/alert_drill_report.md.

You can watch it happen at http://localhost:3000.

The reliability test (tools/reliability_test.py) asks "does the DATA survive a
crash?". This drill asks "would anybody NOTICE the crash, and how fast?".
"""

import json
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

from common.kafka_utils import make_producer
from common.topics import RAW_EARTHQUAKES
from tools.reliability_test import (
    RAW_SQL,
    STORED_SQL,
    build_test_messages,
    check_everything_is_running,
    clean_up,
    count_query,
    docker,
)

PROMETHEUS_URL = "http://localhost:9090"
REPORT_FILE = Path("reports") / "alert_drill_report.md"

# More than the 100 waiting messages that ConsumerLagHigh allows
TEST_EVENT_COUNT = 500

# The two alerts a dead processor should cause (see monitoring/alerts.yml)
EXPECTED_ALERTS = ["ServiceDown", "ConsumerLagHigh"]

# The most seconds each step may take. For an alert that is its "for" time, plus
# up to 45 s because the broker, the collecting, and the rule check each run
# only every 15 s, plus some room for a slow computer.
LIMITS = {
    "ServiceDown fired": 120,
    "ConsumerLagHigh fired": 270,
    "Backlog processed": 120,
    "ServiceDown cleared": 120,
    "ConsumerLagHigh cleared": 180,
}


# --- 1. asking Prometheus ----------------------------------------------------------


def is_about_the_processor(labels):
    """True if an alert is about the service we stop, not about something else."""
    return (
        labels.get("instance") == "processor:9100"
        or labels.get("redpanda_group") == "hazard-processor"
    )


def firing_alerts(answer):
    """The names of our expected alerts that are firing, from Prometheus's answer."""
    names = set()
    for alert in answer["data"]["alerts"]:
        labels = alert["labels"]
        if (
            alert["state"] == "firing"
            and labels["alertname"] in EXPECTED_ALERTS
            and is_about_the_processor(labels)
        ):
            names.add(labels["alertname"])
    return names


def missing_rules(answer):
    """Which of our expected alerts Prometheus has no rule for."""
    loaded = {rule["name"] for group in answer["data"]["groups"] for rule in group["rules"]}
    return [name for name in EXPECTED_ALERTS if name not in loaded]


def ask_prometheus(path, **params):
    response = requests.get(f"{PROMETHEUS_URL}{path}", params=params, timeout=5)
    response.raise_for_status()
    return response.json()


def messages_waiting():
    """The processor's lag according to Prometheus, or None if it is not known yet."""
    query = 'redpanda_kafka_consumer_group_lag_sum{redpanda_group="hazard-processor"}'
    result = ask_prometheus("/api/v1/query", query=query)["data"]["result"]
    return int(float(result[0]["value"][1])) if result else None


# --- 2. the drill ------------------------------------------------------------------


def check_healthy_start():
    """Stop early if there is already a problem: we could not tell ours apart from it."""
    check_everything_is_running()
    try:
        missing = missing_rules(ask_prometheus("/api/v1/rules"))
        firing = firing_alerts(ask_prometheus("/api/v1/alerts"))
        waiting = messages_waiting()
    except requests.RequestException:
        raise SystemExit("Cannot reach Prometheus. Start everything first with: docker compose up -d")
    if missing:
        # An alert without a rule can never fire, and nothing else would tell us
        raise SystemExit(
            f"Prometheus has not loaded the rules for: {', '.join(missing)}. "
            "Run: docker compose restart prometheus, wait a minute, then try again."
        )
    if firing:
        raise SystemExit(f"Already firing: {', '.join(sorted(firing))}. Fix that first, then try again.")
    if waiting is None or waiting > 100:
        raise SystemExit("The processor is still catching up. Wait a minute, then try again.")


def wait_for(steps, started, timeout):
    """Check each step once a second until all are done or time is up.

    steps maps a name to a function that returns True when that step has happened.
    Returns {name: seconds since started, or None if it never happened}.
    """
    times = {name: None for name in steps}
    while time.time() - started < timeout:
        for name, has_happened in steps.items():
            if times[name] is None and has_happened():
                times[name] = round(time.time() - started)
                print(f"   {times[name]:>4} s  {name}")
        if None not in times.values():
            break
        time.sleep(1)
    return times


def alert_step(alert_name, should_fire):
    """Build the function that checks one alert, for wait_for."""

    def has_happened():
        try:
            firing = firing_alerts(ask_prometheus("/api/v1/alerts"))
        except requests.RequestException:
            return False  # one missed answer is no reason to stop; ask again in a second
        return (alert_name in firing) == should_fire

    return has_happened


def send_test_events(run_id):
    messages = build_test_messages(
        run_id, datetime.now(timezone.utc),
        event_count=TEST_EVENT_COUNT, duplicate_count=0, reordered_count=0,
    )
    producer = make_producer(client_id="alert-drill")
    for key, envelope in messages:
        producer.produce(RAW_EARTHQUAKES, key=key, value=json.dumps(envelope))
    if producer.flush(30) > 0:
        raise SystemExit("Could not deliver the test messages to Redpanda. Is it running?")


def run_drill(run_id):
    """Break it, watch, fix it, watch. Returns the seconds each step took."""

    def backlog_processed():
        return count_query(RAW_SQL, run_id) >= TEST_EVENT_COUNT

    print("💥 Stopping the processor")
    docker("stop", "processor")
    stopped = time.time()
    sent = False
    try:
        send_test_events(run_id)
        sent = True
        print(f"📨 Sent {TEST_EVENT_COUNT} test events that nobody is processing. Waiting for the alerts...")
        times = wait_for(
            {f"{name} fired": alert_step(name, should_fire=True) for name in EXPECTED_ALERTS},
            stopped, timeout=max(LIMITS.values()) + 30,
        )
    except BaseException:
        # Something went wrong, or someone pressed Ctrl + C. Never leave the
        # pipeline broken, and let the waiting test events through first:
        # otherwise they would be stored AFTER we delete the others.
        print("🔧 Stopped early. Starting the processor again and cleaning up...")
        docker("start", "processor")
        if sent:
            wait_for({"Backlog processed": backlog_processed}, time.time(), timeout=120)
        raise
    print("🔧 Starting the processor again")
    docker("start", "processor")
    restarted = time.time()
    steps = {"Backlog processed": backlog_processed}
    for name in EXPECTED_ALERTS:
        steps[f"{name} cleared"] = alert_step(name, should_fire=False)
    times.update(wait_for(steps, restarted, timeout=max(LIMITS.values()) + 30))
    return times


# --- 3. the report -----------------------------------------------------------------


def evaluate(times, stored):
    """Turn the measurements into (check, limit, actual, passed) rows."""
    rows = []
    for name, limit in LIMITS.items():
        seconds = times.get(name)
        actual = "never" if seconds is None else f"{seconds} s"
        rows.append((name, f"within {limit} s", actual, seconds is not None and seconds <= limit))
    rows.append(("Test events stored (none lost)", f"{TEST_EVENT_COUNT}", f"{stored}", stored == TEST_EVENT_COUNT))
    return rows


def build_report(run_id, rows):
    passed = all(row[3] for row in rows)
    lines = [
        "# Alert drill report",
        "",
        f"Run `{run_id}` on {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC. "
        f"Result: **{'PASS' if passed else 'FAIL'}**.",
        "",
        f"The processor was stopped, and {TEST_EVENT_COUNT} test events were sent while it was down.",
        "",
        "| Check | Expected | Actual | Result |",
        "|---|---:|---:|---|",
    ]
    for check, expected, actual, row_passed in rows:
        lines.append(f"| {check} | {expected} | {actual} | {'✅ PASS' if row_passed else '❌ FAIL'} |")
    lines += [
        "",
        "Times for \"fired\" count from the moment the processor stopped. Times for \"processed\"",
        "and \"cleared\" count from the moment it was started again.",
        "",
    ]
    return "\n".join(lines), passed


def main():
    check_healthy_start()
    run_id = datetime.now(timezone.utc).strftime("%m%d%H%M%S")
    print(f"Alert drill {run_id}. This takes about 5 minutes. Watch it at http://localhost:3000")
    try:
        times = run_drill(run_id)
        report, passed = build_report(run_id, evaluate(times, count_query(STORED_SQL, run_id)))
    finally:
        clean_up(run_id)
    print()
    print(report)
    REPORT_FILE.parent.mkdir(exist_ok=True)
    REPORT_FILE.write_text(report, encoding="utf-8")
    print(f"Saved to {REPORT_FILE}")
    raise SystemExit(0 if passed else 1)


if __name__ == "__main__":
    main()
