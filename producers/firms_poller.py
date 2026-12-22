"""NASA FIRMS wildfire poller.

Every 5 minutes it downloads satellite fire detections (a CSV file) for North
America over the last 2 days and publishes each detection it has not published
yet to the raw.wildfires topic.

FIRMS rows have no id, so we build one from what makes a detection unique:
satellite + time + exact position.

Run from the project root:  python -m producers.firms_poller
"""

import csv
import io

import requests

from common.config import (
    FIRMS_API_BASE_URL,
    FIRMS_AREA,
    FIRMS_DAY_RANGE,
    FIRMS_POLL_INTERVAL_SECONDS,
    FIRMS_SOURCE,
    HTTP_USER_AGENT,
    firms_map_key,
)
from common.firms import detection_id
from common.kafka_utils import make_producer
from common.topics import RAW_WILDFIRES
from producers.polling import find_new_or_changed, publish, remember_published, run_poller

# A detection never changes, but FIRMS may replace a preliminary "URT" row with
# a final "NRT" one. Watching "version" lets that replacement through to the
# processor, which then sees the same detection id and ignores it if identical.
VERSION_FIELD = "version"

EXPECTED_FIRST_COLUMN = "latitude"


def build_url(map_key):
    """FIRMS area API: /api/area/csv/<key>/<satellite>/<west,south,east,north>/<days>."""
    return (
        f"{FIRMS_API_BASE_URL}/api/area/csv/{map_key}/"
        f"{FIRMS_SOURCE}/{FIRMS_AREA}/{FIRMS_DAY_RANGE}"
    )


def parse_csv(csv_text):
    """Turn the CSV text into a list of records shaped like the other sources.

    Each record is {"id": ..., "properties": {<the CSV row>}} so the shared
    polling helpers (change detection, publishing) work unchanged.
    """
    first_line = csv_text.split("\n", 1)[0]
    if not first_line.startswith(EXPECTED_FIRST_COLUMN):
        # FIRMS answers errors with a plain sentence, e.g. "Invalid MAP_KEY."
        raise ValueError(f"FIRMS did not return CSV data: {first_line[:100]}")

    records = []
    for row in csv.DictReader(io.StringIO(csv_text)):
        records.append({"id": detection_id(row), "properties": row})
    return records


def fetch_detections(map_key):
    response = requests.get(
        build_url(map_key), headers={"User-Agent": HTTP_USER_AGENT}, timeout=60
    )
    response.raise_for_status()
    return parse_csv(response.text)


def main():
    map_key = firms_map_key()
    producer = make_producer(client_id="firms-poller")

    def poll_once(producer, last_seen_versions):
        try:
            records = fetch_detections(map_key)
        except ValueError as error:
            # Not a network problem (for example a bad key): log it and keep going
            print(f"firms: {error}")
            return last_seen_versions

        to_publish = find_new_or_changed(records, last_seen_versions, VERSION_FIELD)
        if not publish(producer, RAW_WILDFIRES, "firms", to_publish):
            print("firms: some messages were not delivered; will retry next poll.")
            return last_seen_versions

        print(f"firms: {len(records)} detections in window; published {len(to_publish)} new.")
        return remember_published(records, VERSION_FIELD)

    run_poller(
        "firms",
        producer,
        poll_once,
        FIRMS_POLL_INTERVAL_SECONDS,
        secrets_to_hide=[map_key],
    )


if __name__ == "__main__":
    main()
