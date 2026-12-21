"""USGS earthquake poller.

Every minute it downloads the USGS "past day" feed and publishes each earthquake
that is new or has changed since the last poll to the raw.earthquakes topic.

Run from the project root:  python -m producers.usgs_poller
"""

from common.config import HTTP_USER_AGENT, POLL_INTERVAL_SECONDS, USGS_FEED_URL
from common.kafka_utils import make_producer
from common.topics import RAW_EARTHQUAKES
from producers.polling import (
    fetch_json,
    find_new_or_changed,
    publish,
    remember_published,
    run_poller,
)

# USGS bumps "updated" every time it revises an earthquake
VERSION_FIELD = "updated"


def poll_once(producer, last_seen_versions):
    """Fetch the feed, publish what changed, and return the new last_seen_versions."""
    feed = fetch_json(USGS_FEED_URL, headers={"User-Agent": HTTP_USER_AGENT})
    features = feed["features"]

    to_publish = find_new_or_changed(features, last_seen_versions, VERSION_FIELD)
    if not publish(producer, RAW_EARTHQUAKES, "usgs", to_publish):
        # Keep the old memory so everything is retried next poll (safe: dedup).
        print("usgs: some messages were not delivered; will retry next poll.")
        return last_seen_versions

    print(f"usgs: feed has {len(features)} earthquakes; published {len(to_publish)} new or changed.")
    return remember_published(features, VERSION_FIELD)


def main():
    producer = make_producer(client_id="usgs-poller")
    run_poller("usgs", producer, poll_once, POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
