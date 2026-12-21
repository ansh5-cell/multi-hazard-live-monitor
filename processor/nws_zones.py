"""Finds a center point for NWS zones, fetching each zone from the API only once."""

import time
from urllib.parse import urlparse

import requests

from common.config import HTTP_USER_AGENT, NWS_API_BASE_URL
from processor.geometry import center_of

HEADERS = {"User-Agent": HTTP_USER_AGENT, "Accept": "application/geo+json"}

FIND_ZONE_SQL = "SELECT latitude, longitude FROM nws_zones WHERE zone_id = %s"

SAVE_ZONE_SQL = """
    INSERT INTO nws_zones (zone_id, name, state, zone_type, latitude, longitude)
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (zone_id) DO NOTHING
"""


def zone_id_from_url(zone_url):
    """'https://api.weather.gov/zones/forecast/AZZ537' -> 'AZZ537'."""
    return zone_url.rstrip("/").rsplit("/", 1)[-1]


def zone_api_url(zone_url):
    """Rebuild a zone URL on our configured NWS base URL (same path, e.g. /zones/forecast/AZZ537).

    In normal use this returns the same URL. It lets tests point at a fake server.
    """
    return NWS_API_BASE_URL.rstrip("/") + urlparse(zone_url).path


def fetch_zone_from_api(zone_url, attempts=3):
    """Download one zone. Returns the zone as a dictionary, or None if NWS has no such zone.

    Temporary errors are retried a few times. If NWS is still unreachable we
    raise, the processor stops WITHOUT committing the Kafka offset, Docker
    restarts it, and the alert is retried. Nothing is lost.
    """
    for attempt in range(1, attempts + 1):
        try:
            response = requests.get(zone_api_url(zone_url), headers=HEADERS, timeout=30)
            if response.status_code == 404:
                return None  # retired or unknown zone: not worth retrying
            response.raise_for_status()
            return response.json()
        except requests.RequestException:
            if attempt == attempts:
                raise
            time.sleep(2 * attempt)  # wait a bit longer after each failure


def zone_record(zone_id, zone):
    """Turn an API zone response (or None) into the values we cache."""
    if zone is None or zone.get("geometry") is None:
        return (zone_id, None, None, None, None, None)
    properties = zone.get("properties", {})
    latitude, longitude = center_of(zone["geometry"])
    return (
        zone_id,
        properties.get("name"),
        properties.get("state"),
        properties.get("type"),
        latitude,
        longitude,
    )


def locate_zone(connection, zone_url, fetch_zone=fetch_zone_from_api):
    """Return (latitude, longitude) for one zone, or None if it has no known shape.

    fetch_zone is a parameter so tests can pass a fake instead of calling NWS.
    """
    zone_id = zone_id_from_url(zone_url)
    row = connection.execute(FIND_ZONE_SQL, (zone_id,)).fetchone()
    if row is None:
        # First time we see this zone: fetch it once and cache the answer
        # (even "no shape", so we never ask again).
        record = zone_record(zone_id, fetch_zone(zone_url))
        connection.execute(SAVE_ZONE_SQL, record)
        row = (record[4], record[5])

    latitude, longitude = row
    if latitude is None:
        return None
    return latitude, longitude


def locate_zones(connection, zone_urls, fetch_zone=fetch_zone_from_api):
    """Return the center points of all zones we can locate (skipping unknown ones)."""
    points = []
    for zone_url in zone_urls:
        point = locate_zone(connection, zone_url, fetch_zone)
        if point is not None:
            points.append(point)
    return points
