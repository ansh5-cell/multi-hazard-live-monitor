"""Reads hazards.normalized and raises cluster alerts.

Run from the project root:  python -m processor.cluster_detector

This is a second, independent consumer: the processor writes the normalized
topic, and this service reads it with its own consumer group and its own
bookmark. If it crashes, events are still stored; it catches up on restart.
"""

import json
import signal
import time
from collections import Counter

import psycopg
from prometheus_client import Counter as MetricCounter
from prometheus_client import Histogram

from common.config import (
    CLUSTER_MIN_EVENTS,
    CLUSTER_MIN_HAZARD_TYPES,
    CLUSTER_MIN_SEVERITY,
    CLUSTER_RADIUS_KM,
    CLUSTER_WINDOW_HOURS,
    postgres_connection_string,
)
from common.kafka_utils import make_consumer
from common.metrics import start_metrics_server
from common.topics import HAZARDS_NORMALIZED
from processor.clusters import ClusterSettings, handle_event, to_datetime
from processor.warehouse import apply_schema

GROUP_ID = "cluster-detector"
SUMMARY_EVERY = 500

CHECKED = MetricCounter(
    "hazard_cluster_checks_total", "Events checked for clusters, by what happened", ["result"]
)
CHECK_SECONDS = Histogram(
    "hazard_cluster_check_seconds",
    "Seconds to check one event for clusters",
    buckets=[0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
)

# The processor sends an event to Kafka a moment BEFORE it commits it to
# Postgres (that order is what makes it crash-safe). So we may read the
# message before the row is visible, and briefly wait for it.
WAIT_FOR_ROW_TRIES = 20
WAIT_FOR_ROW_SECONDS = 0.25
STORED_VERSION_SQL = "SELECT updated_at FROM hazard_events WHERE event_id = %s"


def wait_until_stored(connection, event):
    """True once Postgres has this version (or a newer one) of the event."""
    wanted = to_datetime(event["updated_at"])
    for _ in range(WAIT_FOR_ROW_TRIES):
        row = connection.execute(STORED_VERSION_SQL, (event["event_id"],)).fetchone()
        # End this read so the next try sees freshly committed data
        connection.commit()
        if row is not None and row[0] >= wanted:
            return True
        time.sleep(WAIT_FOR_ROW_SECONDS)
    return False


def treat_sigterm_like_ctrl_c(signal_number, frame):
    """Docker stops containers with SIGTERM; handle it like Ctrl + C."""
    raise KeyboardInterrupt


def main():
    signal.signal(signal.SIGTERM, treat_sigterm_like_ctrl_c)
    start_metrics_server()
    settings = ClusterSettings(
        radius_km=CLUSTER_RADIUS_KM,
        window_hours=CLUSTER_WINDOW_HOURS,
        min_events=CLUSTER_MIN_EVENTS,
        min_hazard_types=CLUSTER_MIN_HAZARD_TYPES,
        min_severity=CLUSTER_MIN_SEVERITY,
    )
    connection = psycopg.connect(postgres_connection_string())
    apply_schema(connection)
    consumer = make_consumer(group_id=GROUP_ID, topics=[HAZARDS_NORMALIZED])
    counts = Counter()

    print(f"Looking for clusters with {settings}. Ctrl + C to stop.")
    try:
        while True:
            message = consumer.poll(timeout=1.0)
            if message is None:
                continue
            if message.error():
                print(f"Kafka error: {message.error()}")
                continue

            started = time.perf_counter()
            event = json.loads(message.value())
            if not wait_until_stored(connection, event):
                print(f"warning: {event['event_id']} not in Postgres yet; checking it anyway")
            try:
                what_happened, cluster_id = handle_event(connection, event, settings)
                connection.commit()
            except Exception:
                connection.rollback()
                raise
            # Only after the database commit do we move the Kafka bookmark
            consumer.commit(message=message, asynchronous=False)

            CHECKED.labels(what_happened).inc()
            CHECK_SECONDS.observe(time.perf_counter() - started)
            counts[what_happened] += 1
            if what_happened in ("new_cluster", "joined"):
                row = connection.execute(
                    "SELECT region, event_count, hazard_types FROM cluster_alerts WHERE cluster_id = %s",
                    (cluster_id,),
                ).fetchone()
                connection.commit()
                region, event_count, hazard_types = row
                label = "NEW CLUSTER" if what_happened == "new_cluster" else "cluster grew"
                print(f"{label} #{cluster_id} near {region}: {event_count} events ({', '.join(hazard_types)})")
            if sum(counts.values()) % SUMMARY_EVERY == 0:
                print(f"Running totals: {dict(counts)}")
    except KeyboardInterrupt:
        print(f"Stopping. Totals this run: {dict(counts)}")
    finally:
        consumer.close()
        connection.close()


if __name__ == "__main__":
    main()
