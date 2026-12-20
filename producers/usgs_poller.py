"""USGS earthquake poller.

Every minute it downloads the USGS "past day" feed and publishes each earthquake
that is new or has changed since the last poll to the raw.earthquakes topic.

Run from the project root:  python -m producers.usgs_poller
"""

import json
import signal
import time
from datetime import datetime, timezone

import requests

from common.config import HTTP_USER_AGENT, POLL_INTERVAL_SECONDS, USGS_FEED_URL
from common.kafka_utils import make_producer
from common.topics import RAW_EARTHQUAKES


def fetch_feed(url):
    """Download the GeoJSON feed and return it as a Python dictionary."""
    response = requests.get(url, headers={"User-Agent": HTTP_USER_AGENT}, timeout=30)
    # Turn HTTP errors (like 500 or 503) into a Python exception instead of
    # silently trying to read an error page as earthquake data.
    response.raise_for_status()
    return response.json()


def build_raw_message(feature, fetched_at):
    """Wrap one earthquake in an "envelope" that records where and when we got it.

    The payload is kept exactly as USGS sent it. Recording fetched_at lets us
    measure delays later (event time vs. when we first saw it).
    """
    return {
        "source": "usgs",
        "fetched_at": fetched_at,
        "payload": feature,
    }


def find_new_or_changed(features, last_seen_updated):
    """Return only the earthquakes we have not published yet, or that USGS revised.

    last_seen_updated maps event id -> the "updated" timestamp we last published.
    Skipping unchanged events keeps the raw topic small: most of the ~200 events
    in the feed are identical from one minute to the next.
    """
    new_or_changed = []
    for feature in features:
        event_id = feature["id"]
        updated = feature["properties"].get("updated")
        if last_seen_updated.get(event_id) != updated:
            new_or_changed.append(feature)
    return new_or_changed


def remember_published(features):
    """Build the new last_seen_updated map from the features currently in the feed.

    We rebuild it from scratch each poll (instead of adding forever), so events
    that drop out of the 24-hour window are forgotten and memory stays small.
    """
    return {feature["id"]: feature["properties"].get("updated") for feature in features}


def publish(producer, features, fetched_at):
    """Send features to Kafka. Returns True only if the broker confirmed every one."""
    failures = []

    def report_delivery(error, message):
        if error is not None:
            failures.append(error)

    for feature in features:
        producer.produce(
            topic=RAW_EARTHQUAKES,
            # Key by event id: every revision of the same earthquake goes to the
            # same partition, so the processor sees its revisions in order.
            key=feature["id"],
            value=json.dumps(build_raw_message(feature, fetched_at)),
            on_delivery=report_delivery,
        )
    not_delivered = producer.flush(timeout=30)
    return not_delivered == 0 and len(failures) == 0


def poll_once(producer, last_seen_updated):
    """Fetch, publish what changed, and return the updated last_seen_updated map."""
    feed = fetch_feed(USGS_FEED_URL)
    fetched_at = datetime.now(timezone.utc).isoformat()
    features = feed["features"]

    to_publish = find_new_or_changed(features, last_seen_updated)
    all_delivered = publish(producer, to_publish, fetched_at)

    if not all_delivered:
        # Keep the old memory, so everything is retried on the next poll.
        # Re-sending is safe because the processor deduplicates.
        print("Some messages were not delivered; will retry them next poll.")
        return last_seen_updated

    print(f"Feed has {len(features)} earthquakes; published {len(to_publish)} new or changed.")
    return remember_published(features)


def treat_sigterm_like_ctrl_c(signal_number, frame):
    """Docker stops containers with SIGTERM; handle it like Ctrl + C."""
    raise KeyboardInterrupt


def main():
    signal.signal(signal.SIGTERM, treat_sigterm_like_ctrl_c)
    producer = make_producer(client_id="usgs-poller")

    # Starts empty, so after a restart we re-publish the whole feed once.
    # That is intentional: it is the simplest way to never miss an event,
    # and duplicates are harmless downstream.
    last_seen_updated = {}

    print(f"Polling {USGS_FEED_URL} every {POLL_INTERVAL_SECONDS} seconds. Ctrl + C to stop.")
    try:
        while True:
            try:
                last_seen_updated = poll_once(producer, last_seen_updated)
            except requests.RequestException as error:
                # Network problems are normal. Log, wait, try again next cycle.
                print(f"Could not fetch the feed: {error}")
            time.sleep(POLL_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("Stopping.")
    finally:
        producer.flush(timeout=10)


if __name__ == "__main__":
    main()
