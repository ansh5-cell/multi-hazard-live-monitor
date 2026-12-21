"""Turns one raw NWS alert message into our common event schema.

Two lookups need the database (which event an update belongs to, and where a
zone is). They are passed in as functions, so this file stays free of
database code and the tests can pass simple fakes.
"""

import re

from processor.errors import InvalidEvent, SkipEvent
from processor.geometry import average_point, center_of

# NWS already rates severity with the CAP standard words. We just number them.
SEVERITY_BY_NWS_WORD = {
    "Extreme": 5,
    "Severe": 4,
    "Moderate": 3,
    "Minor": 2,
    "Unknown": 1,
}

# VTEC codes look like /O.CON.KBOI.HW.W.0002.000000T0000Z-261221T1200Z/
# The 3 letters after "O." are the action. These actions mean "this alert is over":
#   CAN = cancelled, EXP = expired, UPG = upgraded into a different alert
ENDING_VTEC_ACTIONS = {"CAN", "EXP", "UPG"}
VTEC_ACTION_PATTERN = re.compile(r"^/[OTEX]\.([A-Z]{3})\.")

MAX_TITLE_LENGTH = 200


def vtec_actions(properties):
    """Return the set of VTEC action codes in an alert (often just one)."""
    actions = set()
    for vtec in properties.get("parameters", {}).get("VTEC", []):
        match = VTEC_ACTION_PATTERN.match(vtec)
        if match:
            actions.add(match.group(1))
    return actions


def decide_status(properties):
    """'cancelled' if NWS says the alert is over, otherwise 'active'.

    The database turns 'active' into 'updated' when it is not the first version.
    """
    if properties.get("messageType") == "Cancel":
        return "cancelled"
    if vtec_actions(properties) & ENDING_VTEC_ACTIONS:
        return "cancelled"
    return "active"


def build_title(properties):
    """'Freeze Watch - Kofa; Central La Paz', cut to a readable length."""
    title = f"{properties.get('event')} - {properties.get('areaDesc')}"
    if len(title) > MAX_TITLE_LENGTH:
        title = title[: MAX_TITLE_LENGTH - 3] + "..."
    return title


def find_location(feature, locate_zones):
    """Return (latitude, longitude) for an alert, or raise InvalidEvent.

    Use the alert's own polygon when it has one (about 2% of alerts). Otherwise
    average the centers of the zones it covers.
    """
    if feature.get("geometry") is not None:
        return center_of(feature["geometry"])

    zone_urls = feature["properties"].get("affectedZones") or []
    points = locate_zones(zone_urls)
    if not points:
        raise InvalidEvent("alert has no geometry and none of its zones could be located")
    return average_point(points)


def require(value, field_name):
    """Stop with InvalidEvent if a required field is missing."""
    if value is None:
        raise InvalidEvent(f"missing required field: {field_name}")
    return value


def normalize_weather_alert(raw_message, find_chain, locate_zones):
    """Convert {"source", "fetched_at", "payload": <NWS alert feature>} to the common schema.

    find_chain(referenced_alert_ids) -> (event_id, first_sent) or None
    locate_zones(zone_urls) -> list of (latitude, longitude)
    """
    feature = require(raw_message.get("payload"), "payload")
    properties = require(feature.get("properties"), "properties")

    # Tests, drills, and system messages are not real hazards (approved decision)
    if properties.get("status") != "Actual":
        raise SkipEvent(f"not a real alert (status={properties.get('status')})")

    alert_id = require(properties.get("id"), "id")
    sent = require(properties.get("sent"), "sent")
    require(properties.get("event"), "event")

    # Is this an update to an alert we already know? Follow the references.
    referenced_ids = [reference["identifier"] for reference in properties.get("references", [])]
    known_chain = find_chain(referenced_ids)
    if known_chain is not None:
        event_id, first_sent = known_chain
    else:
        # First alert of a chain (or the original was sent before we started)
        event_id = f"nws:{alert_id}"
        first_sent = sent

    latitude, longitude = find_location(feature, locate_zones)
    severity = SEVERITY_BY_NWS_WORD.get(properties.get("severity"), 1)

    return {
        "event_id": event_id,
        "source": "nws",
        "hazard_type": "weather_alert",
        "severity": severity,
        "title": build_title(properties),
        "latitude": latitude,
        "longitude": longitude,
        # When the FIRST alert of the chain was issued, so updates do not move
        # the event in time windows (approved decision)
        "event_time": first_sent,
        # This message's send time decides which version is newer
        "updated_at": sent,
        "ingested_at": raw_message.get("fetched_at"),
        "ends_at": properties.get("ends") or properties.get("expires"),
        "status": decide_status(properties),
        "region": None,  # filled in during Phase 5
        "raw_payload": feature,
    }
