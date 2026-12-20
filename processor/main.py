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
from collections import Counter
from datetime import datetime, timezone

import psycopg

from common.config import postgres_connection_string
from common.kafka_utils import make_consumer, make_producer
from common.topics import HAZARDS_DEAD_LETTER, HAZARDS_NORMALIZED, RAW_EARTHQUAKES
from processor.earthquakes import normalize_earthquake
from processor.errors import InvalidEvent, SkipEvent
from processor.warehouse import apply_schema, save_raw_event, upsert_hazard_event

GROUP_ID = "hazard-processor"

# Which normalizer handles which raw topic. Phases 3 and 4 add entries here.
NORMALIZERS = {
    RAW_EARTHQUAKES: normalize_earthquake,
}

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


def process_message(message, connection, producer):
    """Handle one Kafka message. Returns a short outcome label for logging and counting."""
    try:
        raw_message = json.loads(message.value())
    except json.JSONDecodeError:
        dead_letter = build_dead_letter(message, "value is not valid JSON")
        producer.produce(HAZARDS_DEAD_LETTER, value=json.dumps(dead_letter))
        return "dead_letter"

    save_raw_event(connection, message.topic(), message.partition(), message.offset(), raw_message)

    normalize = NORMALIZERS[message.topic()]
    try:
        event = normalize(raw_message)
    except SkipEvent:
        return "skipped"
    except InvalidEvent as error:
        dead_letter = build_dead_letter(message, str(error))
        producer.produce(HAZARDS_DEAD_LETTER, key=message.key(), value=json.dumps(dead_letter))
        return "dead_letter"

    outcome = upsert_hazard_event(connection, event)
    if outcome in ("inserted", "updated"):
        # Only real changes go downstream, keyed by event_id so each event's
        # versions stay in order within one partition.
        producer.produce(HAZARDS_NORMALIZED, key=event["event_id"], value=json.dumps(event))
    return outcome


def treat_sigterm_like_ctrl_c(signal_number, frame):
    """Docker stops containers with SIGTERM; handle it like Ctrl + C."""
    raise KeyboardInterrupt


def main():
    signal.signal(signal.SIGTERM, treat_sigterm_like_ctrl_c)

    connection = psycopg.connect(postgres_connection_string())
    apply_schema(connection)
    producer = make_producer(client_id="hazard-processor")
    consumer = make_consumer(group_id=GROUP_ID, topics=list(NORMALIZERS.keys()))
    counts = Counter()

    print(f"Processing {list(NORMALIZERS.keys())} as group {GROUP_ID}. Ctrl + C to stop.")
    try:
        while True:
            message = consumer.poll(timeout=1.0)
            if message is None:
                continue
            if message.error():
                print(f"Kafka error: {message.error()}")
                continue

            try:
                outcome = process_message(message, connection, producer)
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
