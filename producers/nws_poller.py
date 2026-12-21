"""National Weather Service alerts poller.

Every minute it downloads all currently active alerts and publishes each alert
we have not published yet to the raw.weather_alerts topic.

NWS never edits an alert in place: an update is a NEW alert with a NEW id
that "references" the old one. So here, "new or changed" simply means "an id
we have not seen". Linking updates to the original happens in the processor.

Run from the project root:  python -m producers.nws_poller
"""

import re

from common.config import HTTP_USER_AGENT, NWS_ALERTS_URL, POLL_INTERVAL_SECONDS
from common.kafka_utils import make_producer
from common.topics import RAW_WEATHER_ALERTS
from producers.polling import (
    fetch_json,
    find_new_or_changed,
    publish,
    remember_published,
    run_poller,
)

VERSION_FIELD = "sent"

# Pulls "KBOI.HW.W.0002" (office, hazard, significance, event number) out of a
# VTEC code like /O.CON.KBOI.HW.W.0002.000000T0000Z-261221T1200Z/
VTEC_EVENT_PATTERN = re.compile(r"^/[OTEX]\.[A-Z]{3}\.([A-Z]{4}\.[A-Z]{2}\.[A-Z]\.\d{4})\.")

# NWS requires a User-Agent that identifies the app and a contact.
# Asking for geo+json gets GeoJSON features (with geometry when available).
HEADERS = {"User-Agent": HTTP_USER_AGENT, "Accept": "application/geo+json"}


def partition_key(feature):
    """Kafka key for an alert: its VTEC event code when it has one, else its own id.

    Why not just the alert id? Every update has a NEW id, so an update could
    land in a different partition than the alert it replaces and be processed
    BEFORE it. All alerts about the same VTEC event share one code, so keying
    by it puts the whole chain in one partition, in order.
    """
    for vtec in feature["properties"].get("parameters", {}).get("VTEC", []):
        match = VTEC_EVENT_PATTERN.match(vtec)
        if match:
            return match.group(1)
    return feature["id"]


def poll_once(producer, last_seen_versions):
    """Fetch active alerts, publish unseen ones, and return the new last_seen_versions."""
    feed = fetch_json(NWS_ALERTS_URL, headers=HEADERS)
    features = feed["features"]

    to_publish = find_new_or_changed(features, last_seen_versions, VERSION_FIELD)
    if not publish(producer, RAW_WEATHER_ALERTS, "nws", to_publish, key_for=partition_key):
        print("nws: some messages were not delivered; will retry next poll.")
        return last_seen_versions

    print(f"nws: {len(features)} active alerts; published {len(to_publish)} new.")
    return remember_published(features, VERSION_FIELD)


def main():
    producer = make_producer(client_id="nws-poller")
    run_poller("nws", producer, poll_once, POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
