"""The hazard processor.

For every raw message it:
  1. saves the raw message to Postgres (bronze table),
  2. normalizes it into the common schema,
  3. upserts it into hazard_events and records history,
  4. publishes new or changed events to hazards.normalized,
  5. sends broken messages to hazards.dead_letter with a reason,
  6. and only then commits the Kafka offset.

Run from the project root:  python -m processor.main
"""

import json
import signal
import time
from collections import Counter
from datetime import datetime, timezone

import psycopg
from prometheus_client import Counter as MetricCounter
from prometheus_client import Histogram

from common.config import STATE_BOUNDARY_FILE, postgres_connection_string
from common.kafka_utils import make_consumer, make_producer
from common.metrics import start_metrics_server
from common.topics import (
    HAZARDS_DEAD_LETTER,
    HAZARDS_NORMALIZED,
    RAW_EARTHQUAKES,
    RAW_WEATHER_ALERTS,
    RAW_WILDFIRES,
)
from processor.earthquakes import normalize_earthquake
from processor.errors import InvalidEvent, SkipEvent
from processor.nws_lineage import find_chain, record_alert
from processor.nws_zones import locate_zones
from processor.quality import record_outcome, validate_event
from processor.regions import RegionTagger
from processor.warehouse import apply_schema, save_raw_event, upsert_hazard_event
from processor.weather_alerts import normalize_weather_alert
from processor.wildfires import normalize_wildfire

GROUP_ID = "hazard-processor"

# Every raw topic the processor reads
RAW_TOPICS = [RAW_EARTHQUAKES, RAW_WEATHER_ALERTS, RAW_WILDFIRES]

# Every outcome a message can have (the same list as the quality_log table)
OUTCOMES = ["inserted", "updated", "unchanged", "skipped", "dead_letter"]

PROCESSED = MetricCounter(
    "hazard_messages_processed_total",
    "Messages fully processed and saved",
    ["source", "outcome"],
)
PROCESSING_SECONDS = Histogram(
    "hazard_message_processing_seconds",
    "Seconds to process one message, including saving it",
    ["source"],
    # Most messages take a few milliseconds. An alert in a zone we have never
    # seen takes longer, because we ask the NWS for the zone's position.
    buckets=[0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
)

# Print a running summary after this many messages
SUMMARY_EVERY = 100


def build_dead_letter(message, reason):
    """Package a bad message with enough context to investigate it later."""
    return {
        "reason": reason,
        "topic": message.topic(),
        "partition": message.partition(),
        "offset": message.offset(),
        "failed_at": datetime.now(timezone.utc).isoformat(),
        # Keep the original bytes as text, even if they are not valid JSON
        "raw_value": message.value().decode("utf-8", errors="replace"),
    }


def normalize(topic, raw_message, connection):
    """Pick the right normalizer for the topic the message came from."""
    if topic == RAW_EARTHQUAKES:
        return normalize_earthquake(raw_message)
    if topic == RAW_WEATHER_ALERTS:
        # Weather alerts need two database lookups; we hand them over as
        # small functions so the normalizer itself stays database-free.
        return normalize_weather_alert(
            raw_message,
            find_chain=lambda alert_ids: find_chain(connection, alert_ids),
            locate_zones=lambda zone_urls: locate_zones(connection, zone_urls),
        )
    if topic == RAW_WILDFIRES:
        return normalize_wildfire(raw_message)
    raise ValueError(f"no normalizer for topic {topic}")


# Events stored before Phase 5 have no region yet
FIND_UNTAGGED_SQL = """
    SELECT event_id, source, latitude, longitude, raw_payload
    FROM hazard_events
    WHERE region IS NULL
"""
SET_REGION_SQL = "UPDATE hazard_events SET region = %s WHERE event_id = %s"


def backfill_missing_regions(connection, tagger):
    """Give a region to every stored event that does not have one. Safe to rerun."""
    rows = connection.execute(FIND_UNTAGGED_SQL).fetchall()
    for event_id, source, latitude, longitude, raw_payload in rows:
        event = {
            "source": source,
            "latitude": latitude,
            "longitude": longitude,
            "raw_payload": raw_payload,
        }
        connection.execute(SET_REGION_SQL, (tagger.region_for_event(event), event_id))
    connection.commit()
    return len(rows)


# Which source each raw topic belongs to (used for the quality log)
SOURCE_FOR_TOPIC = {
    RAW_EARTHQUAKES: "usgs",
    RAW_WEATHER_ALERTS: "nws",
    RAW_WILDFIRES: "firms",
}


def send_to_dead_letter(message, producer, reason):
    dead_letter = build_dead_letter(message, reason)
    producer.produce(HAZARDS_DEAD_LETTER, key=message.key(), value=json.dumps(dead_letter))


def handle_message(message, connection, producer, tagger):
    """Do the work for one message. Returns (outcome, reason)."""
    try:
        raw_message = json.loads(message.value())
    except json.JSONDecodeError:
        reason = "value is not valid JSON"
        send_to_dead_letter(message, producer, reason)
        return "dead_letter", reason

    save_raw_event(connection, message.topic(), message.partition(), message.offset(), raw_message)

    try:
        event = normalize(message.topic(), raw_message, connection)
    except SkipEvent as reason:
        return "skipped", str(reason)
    except InvalidEvent as error:
        send_to_dead_letter(message, producer, str(error))
        return "dead_letter", str(error)

    # Enrichment: which state (or Marine / Outside US) is this event in?
    event["region"] = tagger.region_for_event(event)

    # The data contract: check every rule before anything reaches the warehouse.
    # All broken rules are joined into one reason, e.g.
    # "latitude must be between -90 and 90; severity must be between 1 and 5"
    problems = validate_event(event)
    if problems:
        reason = "; ".join(problems)
        send_to_dead_letter(message, producer, reason)
        return "dead_letter", reason

    outcome = upsert_hazard_event(connection, event)
    if message.topic() == RAW_WEATHER_ALERTS:
        # Remember this alert's chain so its future updates find this event
        alert_id = raw_message["payload"]["properties"]["id"]
        record_alert(connection, alert_id, event["event_id"], event["event_time"])
    if outcome in ("inserted", "updated"):
        # Only real changes go downstream, keyed by event_id so each event's
        # versions stay in order within one partition.
        producer.produce(HAZARDS_NORMALIZED, key=event["event_id"], value=json.dumps(event))
    return outcome, None


def process_message(message, connection, producer, tagger):
    """Handle one Kafka message and log its outcome. Returns the outcome label."""
    outcome, reason = handle_message(message, connection, producer, tagger)
    # Same transaction as the event itself: both are saved, or neither is
    record_outcome(
        connection,
        topic=message.topic(),
        partition=message.partition(),
        offset=message.offset(),
        source=SOURCE_FOR_TOPIC.get(message.topic(), "unknown"),
        outcome=outcome,
        reason=reason,
    )
    return outcome


def start_counters_at_zero():
    """Show every source and outcome from the start, as 0.

    Otherwise the first dead letter would make its counter appear out of nowhere
    at 1, and Prometheus could not see that as an increase.
    """
    for source in SOURCE_FOR_TOPIC.values():
        for outcome in OUTCOMES:
            PROCESSED.labels(source, outcome)


def treat_sigterm_like_ctrl_c(signal_number, frame):
    """Docker stops containers with SIGTERM; handle it like Ctrl + C."""
    raise KeyboardInterrupt


def main():
    signal.signal(signal.SIGTERM, treat_sigterm_like_ctrl_c)

    start_metrics_server()
    start_counters_at_zero()

    connection = psycopg.connect(postgres_connection_string())
    apply_schema(connection)
    tagger = RegionTagger(STATE_BOUNDARY_FILE)
    backfilled = backfill_missing_regions(connection, tagger)
    if backfilled:
        print(f"Tagged {backfilled} stored events that had no region yet.")
    producer = make_producer(client_id="hazard-processor")
    consumer = make_consumer(group_id=GROUP_ID, topics=RAW_TOPICS)
    counts = Counter()

    print(f"Processing {RAW_TOPICS} as group {GROUP_ID}. Ctrl + C to stop.")
    try:
        while True:
            message = consumer.poll(timeout=1.0)
            if message is None:
                continue
            if message.error():
                print(f"Kafka error: {message.error()}")
                continue

            started = time.perf_counter()
            try:
                outcome = process_message(message, connection, producer, tagger)
                # The ORDER of these three steps is what makes restarts safe:
                # 1. flush: wait until Kafka has stored anything we produced
                producer.flush(timeout=30)
                # 2. commit the database transaction (raw + current + history together)
                connection.commit()
            except Exception:
                # Undo this message's half-finished database work, then stop.
                # We did NOT commit the offset, so after a restart this message
                # is read again and retried from the beginning.
                connection.rollback()
                raise

            # 3. only now move the Kafka bookmark past this message
            consumer.commit(message=message, asynchronous=False)

            # Counted last, so a message that failed and is read again counts once
            source = SOURCE_FOR_TOPIC[message.topic()]
            PROCESSED.labels(source, outcome).inc()
            PROCESSING_SECONDS.labels(source).observe(time.perf_counter() - started)

            counts[outcome] += 1
            if outcome in ("inserted", "updated"):
                key = message.key().decode() if message.key() else "?"
                print(f"{outcome:>9}: {key}")
            if sum(counts.values()) % SUMMARY_EVERY == 0:
                print(f"Running totals: {dict(counts)}")
    except KeyboardInterrupt:
        print(f"Stopping. Totals this run: {dict(counts)}")
    finally:
        consumer.close()
        producer.flush(timeout=10)
        connection.close()


if __name__ == "__main__":
    main()
