"""Turns one raw FIRMS fire detection into our common event schema."""

from common.firms import acquisition_time_iso
from processor.errors import InvalidEvent, SkipEvent

# VIIRS writes confidence as a letter: l (low), n (nominal), h (high).
# MODIS writes a number from 0 to 100; below 30 is what NASA calls "low".
LOW_CONFIDENCE_LETTER = "l"
MODIS_LOW_CONFIDENCE_BELOW = 30


def severity_from_frp(frp_megawatts):
    """Map fire radiative power (MW) to our 1-5 severity.

    There is no official scale; these cutoffs are our own, chosen from the
    spread of a real day of North American detections (approved 2026-12-21).
    """
    if frp_megawatts < 5:
        return 1
    if frp_megawatts < 20:
        return 2
    if frp_megawatts < 50:
        return 3
    if frp_megawatts < 100:
        return 4
    return 5


def is_low_confidence(confidence):
    """True for VIIRS 'l', or a MODIS number below 30."""
    confidence = (confidence or "").strip()
    if confidence.isdigit():
        return int(confidence) < MODIS_LOW_CONFIDENCE_BELOW
    return confidence == LOW_CONFIDENCE_LETTER


def read_number(row, field_name):
    """Convert a CSV text field to a float, or raise InvalidEvent."""
    text = row.get(field_name)
    if text is None or text.strip() == "":
        raise InvalidEvent(f"missing required field: {field_name}")
    try:
        return float(text)
    except ValueError:
        raise InvalidEvent(f"{field_name} is not a number: {text!r}")


def normalize_wildfire(raw_message):
    """Convert {"source", "fetched_at", "payload": {"id", "properties": <CSV row>}}."""
    payload = raw_message.get("payload") or {}
    row = payload.get("properties")
    detection_id = payload.get("id")
    if row is None or detection_id is None:
        raise InvalidEvent("missing detection id or row")

    if is_low_confidence(row.get("confidence")):
        raise SkipEvent("low-confidence detection")

    latitude = read_number(row, "latitude")
    longitude = read_number(row, "longitude")
    frp = read_number(row, "frp")
    if not row.get("acq_date") or not row.get("acq_time"):
        raise InvalidEvent("missing acquisition date or time")

    detected_at = acquisition_time_iso(row)
    satellite = row.get("satellite", "?")
    instrument = row.get("instrument", "?")

    return {
        "event_id": f"firms:{detection_id}",
        "source": "firms",
        "hazard_type": "wildfire",
        "severity": severity_from_frp(frp),
        "title": f"Fire detection, {frp:g} MW ({instrument} {satellite})",
        "latitude": latitude,
        "longitude": longitude,
        "event_time": detected_at,
        # A detection is never revised, so its only version is the detection time
        "updated_at": detected_at,
        "ingested_at": raw_message.get("fetched_at"),
        "ends_at": None,
        "status": "active",
        "region": None,  # filled in during Phase 5
        "raw_payload": payload,
    }
