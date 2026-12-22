"""Reliability test: crash parts of the pipeline on purpose, then prove nothing was lost.

Run from the project root, with everything started (docker compose up -d):

    python -m tools.reliability_test            # run the test, then delete the test events
    python -m tools.reliability_test --keep     # run the test and keep the test events

What it does:
1. Sends marked test earthquakes (ids like reliability-<run>-0042) into
   raw.earthquakes, mixed with exact duplicates and with updates sent in the
   wrong order (newer version first).
2. While they are being processed, it kills the processor (kill -9), stops
   Postgres for 20 seconds, and restarts Redpanda.
3. Waits for the pipeline to catch up, counts everything, and writes
   reports/reliability_report.md with a PASS / FAIL line per check.

The test events sit in the open Pacific at magnitude 1, so they are tagged
"Outside US" and are too weak to ever join a cluster.
"""

import argparse
import json
import random
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition

from common.config import KAFKA_BOOTSTRAP_SERVERS, postgres_connection_string
from common.kafka_utils import make_producer
from common.topics import HAZARDS_NORMALIZED, RAW_EARTHQUAKES

EVENT_COUNT = 2500
DUPLICATE_COUNT = 300
REORDERED_COUNT = 200
POSTGRES_OUTAGE_SECONDS = 20
CATCH_UP_TIMEOUT_SECONDS = 600
REPORT_FILE = Path("reports") / "reliability_report.md"


# --- 1. building the test messages (pure functions, unit tested) -----------------


def source_id(run_id, number):
    return f"reliability-{run_id}-{number:04d}"


def make_feature(run_id, number, event_time, version):
    """A USGS-shaped earthquake. Version 2 is the same quake, revised one minute later."""
    updated = event_time + timedelta(minutes=version - 1)
    title = f"M 1.0 - reliability test {number}"
    if version == 2:
        title += " (revised)"
    return {
        "id": source_id(run_id, number),
        "type": "Feature",
        "properties": {
            "mag": 1.0,
            "place": "Reliability test, open Pacific",
            "time": int(event_time.timestamp() * 1000),
            "updated": int(updated.timestamp() * 1000),
            "type": "earthquake",
            "status": "automatic",
            "alert": None,
            "title": title,
        },
        # A 50 x 50 grid of points south of Hawaii, far from any state
        "geometry": {"coordinates": [-150 + (number % 50) * 0.1, 10 + (number // 50) * 0.1, 10.0]},
    }


def build_test_messages(run_id, now, event_count=EVENT_COUNT, duplicate_count=DUPLICATE_COUNT,
                        reordered_count=REORDERED_COUNT, seed=7):
    """Return the list of (key, message) pairs to send, in the order to send them.

    - every event once (version 1)
    - the first `reordered_count` events also get a version 2, sent BEFORE version 1
    - `duplicate_count` other events are sent a second time, unchanged
    """
    shuffler = random.Random(seed)
    fetched_at = now.isoformat()
    messages = []
    for number in range(event_count):
        # Spread event times over the last hour so they look like a normal feed
        event_time = now - timedelta(hours=1) + timedelta(seconds=number)
        envelope_v1 = {"source": "usgs", "fetched_at": fetched_at,
                       "payload": make_feature(run_id, number, event_time, version=1)}
        key = source_id(run_id, number)
        if number < reordered_count:
            envelope_v2 = {"source": "usgs", "fetched_at": fetched_at,
                           "payload": make_feature(run_id, number, event_time, version=2)}
            messages.append((key, envelope_v2))  # the NEWER version arrives first...
        messages.append((key, envelope_v1))      # ...and the older one after it
    duplicates = shuffler.sample(range(reordered_count, event_count), duplicate_count)
    for number in duplicates:
        key = source_id(run_id, number)
        original = next(message for message in messages if message[0] == key)
        messages.append(original)
    return messages


def expected_counts(event_count=EVENT_COUNT, duplicate_count=DUPLICATE_COUNT, reordered_count=REORDERED_COUNT):
    return {
        "messages_sent": event_count + reordered_count + duplicate_count,
        "events": event_count,
        "reordered": reordered_count,
    }


def split_into_batches(items, batch_count):
    size = -(-len(items) // batch_count)  # round up
    return [items[start:start + size] for start in range(0, len(items), size)]


# --- 2. breaking things -----------------------------------------------------------


def docker(*arguments):
    """Run a docker command and wait for it (errors are printed, not raised)."""
    result = subprocess.run(["docker", *arguments], capture_output=True, text=True)
    if result.returncode != 0:
        print(f"   (docker {' '.join(arguments)} said: {result.stderr.strip()})")


def kill_processor():
    print("💥 kill -9 the processor")
    docker("kill", "processor")
    time.sleep(3)
    print("   starting it again")
    docker("start", "processor")


def stop_postgres():
    print(f"💥 stopping Postgres for {POSTGRES_OUTAGE_SECONDS} seconds")
    docker("stop", "postgres")
    time.sleep(POSTGRES_OUTAGE_SECONDS)
    print("   starting Postgres again")
    docker("start", "postgres")
    wait_for_postgres()
    # The processor crashed while the database was gone; make sure it is back
    docker("start", "processor")


def restart_redpanda():
    print("💥 restarting Redpanda (the Kafka broker)")
    print("   (lines like 'Disconnected' or 'Connection refused' are expected while it restarts)")
    docker("restart", "redpanda")
    time.sleep(10)
    docker("start", "processor")


def wait_for_postgres(timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            psycopg.connect(postgres_connection_string(), connect_timeout=2).close()
            return
        except psycopg.OperationalError:
            time.sleep(1)
    raise RuntimeError("Postgres did not come back")


# --- 3. counting ------------------------------------------------------------------


def count_query(sql, run_id):
    """Run a count query with the run's id pattern, retrying while Postgres restarts."""
    pattern = f"reliability-{run_id}-%"
    for _ in range(30):
        try:
            with psycopg.connect(postgres_connection_string(), connect_timeout=3) as connection:
                return connection.execute(sql, {"pattern": pattern, "event_pattern": "usgs:" + pattern}).fetchone()[0]
        except psycopg.OperationalError:
            time.sleep(1)
    raise RuntimeError("Postgres is not answering")


STORED_SQL = "SELECT count(*) FROM hazard_events WHERE event_id LIKE %(event_pattern)s"
RAW_SQL = "SELECT count(*) FROM raw_events WHERE source_event_id LIKE %(pattern)s"
HISTORY_SQL = "SELECT count(*) FROM hazard_event_history WHERE event_id LIKE %(event_pattern)s"
REVISED_SQL = """
    SELECT count(*) FROM hazard_events
    WHERE event_id LIKE %(event_pattern)s AND title LIKE '%%(revised)'
"""
QUALITY_ROWS_SQL = """
    SELECT count(*) FROM quality_log q
    JOIN raw_events r ON r.topic = q.topic AND r.kafka_partition = q."partition" AND r.kafka_offset = q."offset"
    WHERE r.source_event_id LIKE %(pattern)s
"""
DEAD_LETTER_SQL = QUALITY_ROWS_SQL + " AND q.outcome = 'dead_letter'"


def wait_until_partway(run_id, processed_before, batch_size, fraction=1 / 3, timeout=60):
    """Wait until about a third of the batch is processed. Returns how many are still left."""
    target = processed_before + int(batch_size * fraction)
    deadline = time.time() + timeout
    processed = count_query(RAW_SQL, run_id)
    while processed < target and time.time() < deadline:
        time.sleep(0.02)
        processed = count_query(RAW_SQL, run_id)
    return processed_before + batch_size - processed


def wait_until_caught_up(run_id, expected_stored, expected_raw, started_at):
    """Returns (seconds until back to work, seconds until fully caught up).

    "Back to work" = the first new message is processed after the failure ended.
    "Caught up" = every message sent so far is processed. The second also depends
    on how fast the processor works through the backlog, not only on recovery.
    """
    deadline = time.time() + CATCH_UP_TIMEOUT_SECONDS
    raw_at_start = count_query(RAW_SQL, run_id)
    back_to_work = None
    while time.time() < deadline:
        raw_now = count_query(RAW_SQL, run_id)
        if back_to_work is None and (raw_now > raw_at_start or raw_now >= expected_raw):
            back_to_work = round(time.time() - started_at, 1)
        if raw_now >= expected_raw and count_query(STORED_SQL, run_id) >= expected_stored:
            return back_to_work, round(time.time() - started_at, 1)
        time.sleep(0.5)
    return back_to_work, None


def count_normalized_messages(run_id):
    """How many messages about our test events reached hazards.normalized (duplicates included)."""
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": f"reliability-check-{run_id}",
        "enable.auto.commit": False,
    })
    metadata = consumer.list_topics(HAZARDS_NORMALIZED, timeout=10)
    partitions = list(metadata.topics[HAZARDS_NORMALIZED].partitions)
    assignments = []
    end_offsets = {}
    for partition in partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(HAZARDS_NORMALIZED, partition), timeout=10)
        end_offsets[partition] = high
        assignments.append(TopicPartition(HAZARDS_NORMALIZED, partition, low))
    consumer.assign(assignments)

    prefix = f"usgs:reliability-{run_id}-".encode()
    count = 0
    finished = {partition for partition, high in end_offsets.items() if high == 0}
    while len(finished) < len(partitions):
        message = consumer.poll(timeout=5)
        if message is None:
            break
        if message.error():
            continue
        if message.key() and message.key().startswith(prefix):
            count += 1
        if message.offset() >= end_offsets[message.partition()] - 1:
            finished.add(message.partition())
    consumer.close()
    return count


def evaluate(actual, expected):
    """Turn raw counts into (check, expected, actual, passed) rows."""
    return [
        ("Every test event stored (none lost)", expected["events"], actual["stored"],
         actual["stored"] == expected["events"]),
        ("No event stored twice (one current row each)", expected["events"], actual["stored"],
         actual["stored"] == expected["events"]),
        ("Every message kept once in the bronze table", expected["messages_sent"], actual["raw"],
         actual["raw"] == expected["messages_sent"]),
        ("Every message counted once in the quality log", expected["messages_sent"], actual["quality_rows"],
         actual["quality_rows"] == expected["messages_sent"]),
        ("Out-of-order updates end on the newer version", expected["reordered"], actual["revised"],
         actual["revised"] == expected["reordered"]),
        ("Old versions arriving late are not saved as history", expected["events"], actual["history"],
         actual["history"] == expected["events"]),
        ("No test message dead-lettered", 0, actual["dead_letters"], actual["dead_letters"] == 0),
    ]


def build_report(run_id, checks, faults, normalized_count, expected, total_seconds):
    passed = all(row[3] for row in checks)
    lines = [
        "# Reliability test report",
        "",
        f"Run `{run_id}` on {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC. "
        f"Result: **{'PASS' if passed else 'FAIL'}** ({total_seconds:.0f} seconds in total).",
        "",
        f"Sent {expected['messages_sent']:,} messages: {expected['events']:,} test earthquakes, "
        f"{expected['reordered']} of them with a newer version sent first, and "
        f"{expected['messages_sent'] - expected['events'] - expected['reordered']} exact duplicates.",
        "",
        "## Failures injected",
        "",
        "| # | What we broke | Unprocessed messages at that moment | Back to work after (s) | Backlog cleared after (s) |",
        "|---|---|---:|---:|---:|",
    ]
    for number, (name, unprocessed, (back_to_work, caught_up)) in enumerate(faults, start=1):
        back = "never" if back_to_work is None else f"{back_to_work}"
        done = "did not catch up" if caught_up is None else f"{caught_up}"
        lines.append(f"| {number} | {name} | {unprocessed} | {back} | {done} |")
    lines += [
        "",
        "Back to work: seconds from the end of the failure until the first new message was",
        "processed. Backlog cleared: until every message sent so far was processed, which",
        "also depends on processing speed.",
    ]
    lines += ["", "## Checks", "", "| Check | Expected | Actual | Result |", "|---|---:|---:|---|"]
    for name, wanted, actual, ok in checks:
        lines.append(f"| {name} | {wanted:,} | {actual:,} | {'✅ PASS' if ok else '❌ FAIL'} |")
    extra = normalized_count - expected["events"]
    lines += [
        "",
        "## Duplicates in the hazards.normalized topic",
        "",
        f"{normalized_count:,} messages about the test events reached `hazards.normalized` "
        f"for {expected['events']:,} events "
        f"({max(extra, 0)} {'repeat' if extra == 1 else 'repeats'}).",
        "",
        "Repeats are expected: if the processor is killed after sending to Kafka but before",
        "committing to Postgres, it re-reads the message after restarting and sends it again.",
        "This is at-least-once delivery. Every consumer of the topic ignores repeats (the",
        "cluster detector's membership rows have a primary key), so the end result is still",
        "exactly-once. The checks above prove that for the database.",
        "",
    ]
    return "\n".join(lines), passed


# --- 4. cleaning up ---------------------------------------------------------------

CLEANUP_SQL = [
    "DELETE FROM fact_hazard_events WHERE event_id LIKE %(event_pattern)s",
    "DELETE FROM cluster_members WHERE event_id LIKE %(event_pattern)s",
    "DELETE FROM hazard_event_history WHERE event_id LIKE %(event_pattern)s",
    "DELETE FROM hazard_events WHERE event_id LIKE %(event_pattern)s",
    """DELETE FROM quality_log q USING raw_events r
       WHERE r.topic = q.topic AND r.kafka_partition = q."partition" AND r.kafka_offset = q."offset"
         AND r.source_event_id LIKE %(pattern)s""",
    "DELETE FROM raw_events WHERE source_event_id LIKE %(pattern)s",
]


def clean_up(run_id):
    pattern = f"reliability-{run_id}-%"
    with psycopg.connect(postgres_connection_string()) as connection:
        for sql in CLEANUP_SQL:
            connection.execute(sql, {"pattern": pattern, "event_pattern": "usgs:" + pattern})
    print("🧹 Deleted the test events from Postgres.")


# --- the test itself --------------------------------------------------------------


def check_everything_is_running():
    """Stop early, with a clear message, if the pipeline is not up."""
    result = subprocess.run(
        ["docker", "inspect", "--format", "{{.State.Running}}", "processor", "postgres", "redpanda"],
        capture_output=True, text=True,
    )
    if result.returncode != 0 or "false" in result.stdout:
        raise SystemExit("The pipeline is not running. Start it first with: docker compose up -d")
    try:
        psycopg.connect(postgres_connection_string(), connect_timeout=3).close()
    except psycopg.OperationalError:
        raise SystemExit("Cannot reach Postgres. Start it first with: docker compose up -d")


def main():
    parser = argparse.ArgumentParser(description="Reliability test")
    parser.add_argument("--keep", action="store_true", help="keep the test events afterwards")
    keep = parser.parse_args().keep

    run_id = datetime.now(timezone.utc).strftime("%m%d%H%M%S")
    now = datetime.now(timezone.utc)
    messages = build_test_messages(run_id, now)
    expected = expected_counts()
    batches = split_into_batches(messages, 4)
    faults_in_order = [
        ("kill -9 the processor (1st time)", kill_processor),
        ("kill -9 the processor (2nd time)", kill_processor),
        (f"stop Postgres for {POSTGRES_OUTAGE_SECONDS} s", stop_postgres),
        ("restart Redpanda, then kill -9 the processor (3rd time)",
         lambda: (restart_redpanda(), kill_processor())),
    ]

    check_everything_is_running()
    print(f"Reliability test run {run_id}: sending {len(messages):,} messages in 4 batches.")
    started = time.time()
    producer = make_producer(client_id="reliability-test")
    faults = []
    sent_so_far = 0
    for batch, (fault_name, break_something) in zip(batches, faults_in_order):
        for key, envelope in batch:
            producer.produce(RAW_EARTHQUAKES, key=key, value=json.dumps(envelope))
            producer.poll(0)
        if producer.flush(30) > 0:
            raise SystemExit("Could not deliver the test messages to Redpanda. Is it running?")
        sent_so_far += len(batch)
        print(f"📨 sent {sent_so_far:,} / {len(messages):,} messages")
        # Break something while the processor is partway through the batch, not
        # after it has finished (a fast computer can finish 750 messages in a second)
        unprocessed = wait_until_partway(run_id, sent_so_far - len(batch), len(batch))
        print(f"   {unprocessed} messages still unprocessed when it broke")
        break_something()
        fault_ended = time.time()
        events_so_far = len({key for key, _ in messages[:sent_so_far]})
        back_to_work, caught_up = wait_until_caught_up(run_id, events_so_far, sent_so_far, fault_ended)
        if caught_up is None:
            print("❌ did not catch up")
        else:
            print(f"✅ back to work after {back_to_work} s, backlog cleared after {caught_up} s")
        faults.append((fault_name, unprocessed, (back_to_work, caught_up)))

    print("Counting...")
    actual = {
        "stored": count_query(STORED_SQL, run_id),
        "raw": count_query(RAW_SQL, run_id),
        "quality_rows": count_query(QUALITY_ROWS_SQL, run_id),
        "revised": count_query(REVISED_SQL, run_id),
        "history": count_query(HISTORY_SQL, run_id),
        "dead_letters": count_query(DEAD_LETTER_SQL, run_id),
    }
    normalized_count = count_normalized_messages(run_id)
    checks = evaluate(actual, expected)
    report, passed = build_report(run_id, checks, faults, normalized_count, expected, time.time() - started)
    print()
    print(report)
    REPORT_FILE.parent.mkdir(exist_ok=True)
    REPORT_FILE.write_text(report, encoding="utf-8")
    print(f"Saved to {REPORT_FILE}")

    if not keep:
        clean_up(run_id)
    raise SystemExit(0 if passed else 1)


if __name__ == "__main__":
    main()
