"""Cluster detection: several hazard TYPES close together in place and time.

Example: four wildfire detections and a High Wind Warning within 50 km and
6 hours of each other. Many fire pixels alone are just one big fire, so a
cluster needs at least two different hazard types.

The pure functions at the top (distance, time gaps, the rule) have no
database code, so they are easy to test. The functions below them read and
write the cluster tables.
"""

import math
from collections import namedtuple
from datetime import datetime, timedelta

EARTH_RADIUS_KM = 6371.0
KM_PER_DEGREE_LATITUDE = 111.32

ClusterSettings = namedtuple(
    "ClusterSettings",
    ["radius_km", "window_hours", "min_events", "min_hazard_types", "min_severity"],
)


# --- pure functions -------------------------------------------------------------


def haversine_km(latitude_1, longitude_1, latitude_2, longitude_2):
    """Distance in km between two points on the Earth's surface ("as the crow flies")."""
    lat1 = math.radians(latitude_1)
    lat2 = math.radians(latitude_2)
    lat_change = math.radians(latitude_2 - latitude_1)
    lon_change = math.radians(longitude_2 - longitude_1)
    a = math.sin(lat_change / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(lon_change / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def search_box(latitude, longitude, radius_km):
    """A latitude/longitude box that surely contains every point within radius_km.

    Postgres can find points in a box quickly with an index; we then measure
    the true distance only for the few points inside the box.
    A degree of longitude gets shorter toward the poles, so the box is wider there.
    """
    lat_degrees = radius_km / KM_PER_DEGREE_LATITUDE
    shrink = max(math.cos(math.radians(latitude)), 0.01)  # avoid dividing by ~0 at the poles
    lon_degrees = radius_km / (KM_PER_DEGREE_LATITUDE * shrink)
    return (
        latitude - lat_degrees,
        latitude + lat_degrees,
        longitude - lon_degrees,
        longitude + lon_degrees,
    )


def to_datetime(value):
    """Accept a datetime or an ISO text timestamp (Kafka messages carry text)."""
    if value is None or isinstance(value, datetime):
        return value
    return datetime.fromisoformat(value)


def active_period(event):
    """(start, end) of when an event was happening.

    A weather alert is in effect from when it was issued until it ends.
    An earthquake or fire detection is a single moment, so start == end.
    """
    start = to_datetime(event["event_time"])
    end = to_datetime(event.get("ends_at")) or start
    return start, max(start, end)


def time_gap(period_1, period_2):
    """How far apart two (start, end) periods are. Zero if they overlap."""
    start_1, end_1 = period_1
    start_2, end_2 = period_2
    if start_2 > end_1:
        return start_2 - end_1
    if start_1 > end_2:
        return start_1 - end_2
    return timedelta(0)


def is_close(event_1, event_2, settings):
    """True if two events are within the cluster radius AND time window."""
    distance = haversine_km(
        event_1["latitude"], event_1["longitude"], event_2["latitude"], event_2["longitude"]
    )
    if distance > settings.radius_km:
        return False
    gap = time_gap(active_period(event_1), active_period(event_2))
    return gap <= timedelta(hours=settings.window_hours)


def meets_cluster_rule(events, settings):
    """Enough events, and enough DIFFERENT hazard types, to call it a cluster?"""
    hazard_types = {event["hazard_type"] for event in events}
    return len(events) >= settings.min_events and len(hazard_types) >= settings.min_hazard_types


# --- database functions ---------------------------------------------------------

def counts_toward_clusters(event, settings):
    """Cancelled events and events below the minimum severity never count."""
    return event["status"] != "cancelled" and event["severity"] >= settings.min_severity


# Cancelled events (deleted earthquakes, cancelled alerts) and weak events never count.
NEARBY_EVENTS_SQL = """
    SELECT event_id, hazard_type, latitude, longitude, event_time, ends_at
    FROM hazard_events
    WHERE latitude BETWEEN %(min_lat)s AND %(max_lat)s
      AND longitude BETWEEN %(min_lon)s AND %(max_lon)s
      AND status <> 'cancelled'
      AND severity >= %(min_severity)s
      AND event_time <= %(latest)s
      AND coalesce(ends_at, event_time) >= %(earliest)s
"""

NEARBY_CLUSTERS_SQL = """
    SELECT cluster_id, center_latitude, center_longitude
    FROM cluster_alerts
    WHERE center_latitude BETWEEN %(min_lat)s AND %(max_lat)s
      AND center_longitude BETWEEN %(min_lon)s AND %(max_lon)s
      AND first_event_time <= %(latest)s
      AND last_event_time >= %(earliest)s
"""

CREATE_CLUSTER_SQL = """
    INSERT INTO cluster_alerts (
        center_latitude, center_longitude, first_event_time, last_event_time,
        closes_at, event_count, hazard_types, max_severity
    ) VALUES (0, 0, now(), now(), now(), 0, '{}', 1)
    RETURNING cluster_id
"""

ADD_MEMBER_SQL = """
    INSERT INTO cluster_members (cluster_id, event_id) VALUES (%s, %s)
    ON CONFLICT DO NOTHING
"""

# Recalculate a cluster's summary from its (not cancelled) members.
# mode() picks the most common region.
RECALCULATE_SQL = """
    UPDATE cluster_alerts AS c
    SET center_latitude  = s.center_latitude,
        center_longitude = s.center_longitude,
        region           = s.region,
        first_event_time = s.first_event_time,
        last_event_time  = s.last_event_time,
        closes_at        = s.last_event_time + make_interval(secs => %(window_seconds)s),
        event_count      = s.event_count,
        hazard_types     = s.hazard_types,
        max_severity     = s.max_severity,
        updated_at       = now()
    FROM (
        SELECT
            avg(e.latitude)                              AS center_latitude,
            avg(e.longitude)                             AS center_longitude,
            mode() WITHIN GROUP (ORDER BY e.region)      AS region,
            min(e.event_time)                            AS first_event_time,
            max(e.event_time)                            AS last_event_time,
            count(*)                                     AS event_count,
            array_agg(DISTINCT e.hazard_type ORDER BY e.hazard_type) AS hazard_types,
            max(e.severity)                              AS max_severity
        FROM cluster_members m
        JOIN hazard_events e ON e.event_id = m.event_id
        WHERE m.cluster_id = %(cluster_id)s
          AND e.status <> 'cancelled'
          AND e.severity >= %(min_severity)s
    ) AS s
    WHERE c.cluster_id = %(cluster_id)s AND s.event_count > 0
    RETURNING c.event_count, c.hazard_types, c.region
"""

CLUSTERS_OF_EVENT_SQL = "SELECT cluster_id FROM cluster_members WHERE event_id = %s"


def query_window(event, settings):
    """Search parameters: the box around the event, and its period widened by the window."""
    start, end = active_period(event)
    window = timedelta(hours=settings.window_hours)
    min_lat, max_lat, min_lon, max_lon = search_box(
        event["latitude"], event["longitude"], settings.radius_km
    )
    return {
        "min_lat": min_lat, "max_lat": max_lat, "min_lon": min_lon, "max_lon": max_lon,
        "earliest": start - window, "latest": end + window,
        "min_severity": settings.min_severity,
    }


def find_nearby_events(connection, event, settings):
    """Every stored event close to this one in place and time (including itself)."""
    columns = ["event_id", "hazard_type", "latitude", "longitude", "event_time", "ends_at"]
    rows = connection.execute(NEARBY_EVENTS_SQL, query_window(event, settings)).fetchall()
    candidates = [dict(zip(columns, row)) for row in rows]
    # The box is a rough filter; keep only events truly within the radius and window
    return [other for other in candidates if is_close(event, other, settings)]


def find_cluster_to_join(connection, event, settings):
    """The nearest existing cluster this event belongs to, or None."""
    rows = connection.execute(NEARBY_CLUSTERS_SQL, query_window(event, settings)).fetchall()
    best_id = None
    best_distance = None
    for cluster_id, center_latitude, center_longitude in rows:
        distance = haversine_km(event["latitude"], event["longitude"], center_latitude, center_longitude)
        if distance <= settings.radius_km and (best_distance is None or distance < best_distance):
            best_id = cluster_id
            best_distance = distance
    return best_id


def recalculate(connection, cluster_id, settings):
    params = {
        "cluster_id": cluster_id,
        "window_seconds": settings.window_hours * 3600,
        "min_severity": settings.min_severity,
    }
    return connection.execute(RECALCULATE_SQL, params).fetchone()


def add_member(connection, cluster_id, event_id):
    """Returns True if the event was new to the cluster."""
    return connection.execute(ADD_MEMBER_SQL, (cluster_id, event_id)).rowcount == 1


CLUSTER_AREA_SQL = """
    SELECT center_latitude, center_longitude, first_event_time, last_event_time
    FROM cluster_alerts WHERE cluster_id = %s
"""


def absorb_nearby_events(connection, cluster_id, settings):
    """Add every event close to the cluster's center and time span.

    Without this, which events end up in a cluster would depend on the ORDER
    they arrived in: a fire that came before the cluster existed would only be
    added if it happened to be near the event that started it. Sweeping
    around the center makes the result the same however the events arrive
    (apart from events right at the edge, because the center moves a little).
    """
    center_latitude, center_longitude, first, last = connection.execute(
        CLUSTER_AREA_SQL, (cluster_id,)
    ).fetchone()
    # Pretend the cluster is one event at its center, lasting its whole time span
    cluster_as_event = {
        "latitude": center_latitude,
        "longitude": center_longitude,
        "event_time": first,
        "ends_at": last,
    }
    for neighbor in find_nearby_events(connection, cluster_as_event, settings):
        add_member(connection, cluster_id, neighbor["event_id"])
    recalculate(connection, cluster_id, settings)


def handle_event(connection, event, settings):
    """Update clusters for one normalized event.

    Returns (what_happened, cluster_id), where what_happened is one of
    "new_cluster", "joined", "refreshed" (an existing member changed), or "none".
    """
    # 1. If this event is already in a cluster, its change (new severity,
    #    cancellation) may change that cluster's numbers. A member that is
    #    cancelled or drops below the minimum severity stops being counted.
    already_in = [row[0] for row in connection.execute(CLUSTERS_OF_EVENT_SQL, (event["event_id"],))]
    for cluster_id in already_in:
        recalculate(connection, cluster_id, settings)
    if already_in:
        return "refreshed", already_in[0]

    # 2. Cancelled or weak events never start or join a cluster
    if not counts_toward_clusters(event, settings):
        return "none", None

    # 3. Near a cluster that already exists? Join it instead of starting another.
    cluster_id = find_cluster_to_join(connection, event, settings)
    if cluster_id is not None:
        add_member(connection, cluster_id, event["event_id"])
        recalculate(connection, cluster_id, settings)
        absorb_nearby_events(connection, cluster_id, settings)
        return "joined", cluster_id

    # 4. Otherwise, do this event and its neighbors form a new cluster?
    neighbors = find_nearby_events(connection, event, settings)
    if not meets_cluster_rule(neighbors, settings):
        return "none", None
    cluster_id = connection.execute(CREATE_CLUSTER_SQL).fetchone()[0]
    for neighbor in neighbors:
        add_member(connection, cluster_id, neighbor["event_id"])
    recalculate(connection, cluster_id, settings)
    absorb_nearby_events(connection, cluster_id, settings)
    return "new_cluster", cluster_id
