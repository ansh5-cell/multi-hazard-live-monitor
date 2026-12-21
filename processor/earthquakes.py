"""Turns one raw USGS earthquake message into our common event schema.

This file has no Kafka or Postgres code on purpose: pure functions that take a
dictionary and return a dictionary are easy to test and easy to explain.
"""

from datetime import datetime, timezone

from processor.errors import InvalidEvent, SkipEvent

# USGS also reports human-made events such as "quarry blast" and "explosion".
# We only keep natural earthquakes (approved design decision).
NATURAL_EVENT_TYPES = {"earthquake"}


def severity_from_magnitude(magnitude):
    """Map magnitude to our 1-5 severity, following the USGS descriptive scale."""
    if magnitude < 2.5:
        return 1  # usually not felt
    if magnitude < 4.0:
        return 2  # minor, often felt
    if magnitude < 5.0:
        return 3  # light, noticeable shaking
    if magnitude < 6.0:
        return 4  # moderate, possible damage
    return 5  # strong or worse


def apply_pager_alert(severity, alert):
    """Raise severity when USGS PAGER expects serious impact on people.

    PAGER can only raise severity, never lower it: a big quake in the ocean
    with a green alert is still a big quake.
    """
    if alert == "red":
        return 5
    if alert == "orange":
        return max(severity, 4)
    return severity


def epoch_ms_to_iso(milliseconds):
    """USGS times are milliseconds since 1970-01-01 UTC. Convert to an ISO string."""
    moment = datetime.fromtimestamp(milliseconds / 1000, tz=timezone.utc)
    return moment.isoformat()


def require(value, field_name):
    """Stop with InvalidEvent if a required field is missing."""
    if value is None:
        raise InvalidEvent(f"missing required field: {field_name}")
    return value


def normalize_earthquake(raw_message):
    """Convert {"source", "fetched_at", "payload": <GeoJSON feature>} to the common schema."""
    feature = require(raw_message.get("payload"), "payload")
    properties = require(feature.get("properties"), "properties")

    event_type = properties.get("type")
    if event_type not in NATURAL_EVENT_TYPES:
        raise SkipEvent(f"not a natural earthquake (type={event_type})")

    source_id = require(feature.get("id"), "id")
    magnitude = require(properties.get("mag"), "mag")
    event_time_ms = require(properties.get("time"), "time")
    updated_ms = require(properties.get("updated"), "updated")

    geometry = require(feature.get("geometry"), "geometry")
    coordinates = require(geometry.get("coordinates"), "coordinates")
    if len(coordinates) < 2:
        raise InvalidEvent("coordinates must contain longitude and latitude")
    # GeoJSON order is [longitude, latitude, depth]. Longitude comes FIRST.
    longitude = coordinates[0]
    latitude = coordinates[1]

    severity = severity_from_magnitude(magnitude)
    severity = apply_pager_alert(severity, properties.get("alert"))

    # USGS marks retracted events as "deleted". Everything else is active;
    # the database decides later whether an active event is new or an update.
    if properties.get("status") == "deleted":
        status = "cancelled"
    else:
        status = "active"

    return {
        "event_id": f"usgs:{source_id}",
        "source": "usgs",
        "hazard_type": "earthquake",
        "severity": severity,
        "title": properties.get("title") or f"M {magnitude} earthquake",
        "latitude": latitude,
        "longitude": longitude,
        "event_time": epoch_ms_to_iso(event_time_ms),
        "updated_at": epoch_ms_to_iso(updated_ms),
        "ingested_at": raw_message.get("fetched_at"),
        "ends_at": None,  # earthquakes do not have an end time
        "status": status,
        "region": None,  # filled in during Phase 5
        "raw_payload": feature,
    }
