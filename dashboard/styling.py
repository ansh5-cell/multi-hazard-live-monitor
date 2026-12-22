"""Colors, sizes, and text formatting for the dashboard (no Streamlit here, so it is testable)."""

from datetime import datetime, timezone

# [red, green, blue, opacity] for each hazard type. Chosen to be easy to tell
# apart, including for the most common kinds of color blindness.
HAZARD_COLORS = {
    "earthquake": [140, 81, 10, 200],      # brown
    "weather_alert": [33, 113, 181, 170],  # blue
    "wildfire": [215, 48, 39, 200],        # red
}
HAZARD_LABELS = {
    "earthquake": "🟤 Earthquakes",
    "weather_alert": "🔵 Weather alerts",
    "wildfire": "🔴 Wildfires",
}


def color_for(hazard_type):
    return HAZARD_COLORS.get(hazard_type, [120, 120, 120, 160])


def radius_for(severity):
    """Dot radius in meters: severity 1 is 3 km, severity 5 is 15 km.

    The map also clamps it between a few pixels and 18 pixels, so dots stay
    visible when zoomed out and do not cover a whole city when zoomed in.
    """
    return 3000 * severity


def describe_age(moment, now=None):
    """'3 min ago' style text."""
    if now is None:
        now = datetime.now(timezone.utc)
    minutes = int((now - moment).total_seconds() // 60)
    if minutes < 1:
        return "just now"
    if minutes < 60:
        return f"{minutes} min ago"
    hours = minutes // 60
    if hours < 48:
        return f"{hours} h ago"
    return f"{hours // 24} days ago"


def prepare_map_points(events):
    """Add the color, size, and tooltip text columns the map needs.

    pydeck sends data to the browser as JSON, so timestamps become text.
    """
    points = events.copy()
    points["color"] = points["hazard_type"].map(color_for)
    points["radius"] = points["severity"].map(radius_for)
    points["when"] = points["event_time"].map(lambda moment: moment.strftime("%b %d %H:%M UTC"))
    points["kind"] = points["hazard_type"].map(lambda kind: HAZARD_LABELS.get(kind, kind))
    return points[["latitude", "longitude", "color", "radius", "title", "kind", "severity", "when", "region"]]
