"""Shared building blocks for every poller (USGS, NWS, and later FIRMS).

Each poller only has to say WHERE to fetch from and WHICH field tells us a
record changed. Everything else (change detection, publishing, the loop)
lives here once, so all pollers behave the same way.
"""

import json
import signal
import time
from datetime import datetime, timezone

import requests
from prometheus_client import Counter, Histogram

from common.metrics import LAST_SUCCESS, start_metrics_server

POLLS = Counter("hazard_polls_total", "Times we asked a source for data", ["source", "result"])
POLL_SECONDS = Histogram(
    "hazard_poll_seconds",
    "Seconds to download a feed and publish what changed",
    ["source"],
    buckets=[0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60],
)
PUBLISHED = Counter("hazard_records_published_total", "Records sent to Kafka", ["source"])


class PollFailed(Exception):
    """This poll did not work (bad answer, or Kafka did not confirm). Try again next time."""


def find_new_or_changed(features, last_seen_versions, version_field):
    """Return only records we have not published yet, or whose version changed.

    last_seen_versions maps record id -> the version we last published.
    version_field is the property that changes when the source revises a
    record ("updated" for USGS, "sent" for NWS).
    """
    new_or_changed = []
    for feature in features:
        record_id = feature["id"]
        version = feature["properties"].get(version_field)
        if last_seen_versions.get(record_id) != version:
            new_or_changed.append(feature)
    return new_or_changed


def remember_published(features, version_field):
    """Build the new last_seen_versions map from the records currently in the feed.

    Rebuilt from scratch each poll (instead of growing forever), so records
    that leave the feed are forgotten and memory stays small.
    """
    return {feature["id"]: feature["properties"].get(version_field) for feature in features}


def build_raw_message(source, feature, fetched_at):
    """Wrap one record in an envelope that says where and when we got it.

    The payload is kept exactly as the source sent it.
    """
    return {"source": source, "fetched_at": fetched_at, "payload": feature}


def key_by_id(feature):
    """Default Kafka key: the record's own id."""
    return feature["id"]


def publish(producer, topic, source, features, key_for=key_by_id):
    """Send records to Kafka. True only if the broker confirmed every one.

    key_for(feature) picks the Kafka key. Records with the same key go to the
    same partition, which is the only place Kafka guarantees order.
    """
    fetched_at = datetime.now(timezone.utc).isoformat()
    failures = []

    def report_delivery(error, message):
        if error is not None:
            failures.append(error)

    for feature in features:
        producer.produce(
            topic=topic,
            key=key_for(feature),
            value=json.dumps(build_raw_message(source, feature, fetched_at)),
            on_delivery=report_delivery,
        )
    not_delivered = producer.flush(timeout=30)
    delivered = not_delivered == 0 and len(failures) == 0
    if delivered:
        PUBLISHED.labels(source).inc(len(features))
    return delivered


def fetch_json(url, headers):
    """Download a URL and return the parsed JSON. Raises on HTTP errors."""
    response = requests.get(url, headers=headers, timeout=30)
    # Turn HTTP errors (500, 503, ...) into an exception instead of
    # silently reading an error page as data.
    response.raise_for_status()
    return response.json()


def treat_sigterm_like_ctrl_c(signal_number, frame):
    """Docker stops containers with SIGTERM; handle it like Ctrl + C."""
    raise KeyboardInterrupt


def hide_secrets(text, secrets):
    """Replace each secret (like an API key inside a URL) with *** before logging.

    Error messages from requests include the full URL, and the FIRMS key is part
    of the URL. Logs get copied around, so secrets must never appear in them.
    """
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    return text


def poll_and_measure(name, producer, poll_once, last_seen_versions, secrets_to_hide=()):
    """Poll once and record how it went. Returns the new last_seen_versions.

    After a failure the old memory is kept, so everything is retried next time.
    """
    started = time.perf_counter()
    try:
        new_versions = poll_once(producer, last_seen_versions)
    except (requests.RequestException, PollFailed) as error:
        # Network problems are normal. Log, wait, try again next cycle.
        print(f"{name}: poll failed: {hide_secrets(str(error), secrets_to_hide)}")
        POLLS.labels(name, "failure").inc()
        return last_seen_versions
    POLLS.labels(name, "success").inc()
    POLL_SECONDS.labels(name).observe(time.perf_counter() - started)
    LAST_SUCCESS.labels(name).set_to_current_time()
    return new_versions


def run_poller(name, producer, poll_once, interval_seconds, secrets_to_hide=()):
    """Call poll_once forever, every interval_seconds, until stopped.

    poll_once receives the previous last_seen_versions and returns the new one.
    It starts empty, so after a restart the whole feed is published once.
    That is the simplest way to never miss a record, and duplicates are
    harmless because the processor deduplicates.
    """
    signal.signal(signal.SIGTERM, treat_sigterm_like_ctrl_c)
    start_metrics_server()
    # Show both results from the start, as 0. Otherwise the first failure would
    # appear out of nowhere, and Prometheus could not see it as an increase.
    for result in ("success", "failure"):
        POLLS.labels(name, result)
    last_seen_versions = {}
    print(f"{name}: polling every {interval_seconds} seconds. Ctrl + C to stop.")
    try:
        while True:
            last_seen_versions = poll_and_measure(
                name, producer, poll_once, last_seen_versions, secrets_to_hide
            )
            time.sleep(interval_seconds)
    except KeyboardInterrupt:
        print(f"{name}: stopping.")
    finally:
        producer.flush(timeout=10)
