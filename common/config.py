"""Reads project settings from environment variables.

Settings live in the .env file (never committed). Keeping them out of the code
means the same code runs on your Mac, inside Docker, or on a server just by
changing the environment, and passwords never end up in git.
"""

import os

from dotenv import load_dotenv

# Copy the values from .env into os.environ. Variables that are already set
# (for example by Docker Compose) win over the file.
load_dotenv()


def get_setting(name, default=None):
    """Return an environment variable, or stop with a clear message if it is missing."""
    value = os.environ.get(name, default)
    if value is None or value == "":
        raise RuntimeError(
            f"Missing setting {name}. Did you copy .env.example to .env and fill it in?"
        )
    return value


KAFKA_BOOTSTRAP_SERVERS = get_setting("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")

POSTGRES_HOST = get_setting("POSTGRES_HOST", "localhost")
POSTGRES_PORT = get_setting("POSTGRES_PORT", "5433")
POSTGRES_USER = get_setting("POSTGRES_USER", "hazards")
POSTGRES_PASSWORD = get_setting("POSTGRES_PASSWORD")
POSTGRES_DB = get_setting("POSTGRES_DB", "hazards")


# --- Data sources ---
# Every request we send identifies the app, as NWS requires and USGS appreciates.
HTTP_USER_AGENT = get_setting(
    "NWS_USER_AGENT", "(multi-hazard-live-monitor, contact-not-set@example.com)"
)
USGS_FEED_URL = get_setting(
    "USGS_FEED_URL",
    "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson",
)
NWS_ALERTS_URL = get_setting("NWS_ALERTS_URL", "https://api.weather.gov/alerts/active")
NWS_API_BASE_URL = get_setting("NWS_API_BASE_URL", "https://api.weather.gov")

# USGS regenerates its feeds about once a minute, so polling faster gains nothing.
POLL_INTERVAL_SECONDS = int(get_setting("POLL_INTERVAL_SECONDS", "60"))


# --- NASA FIRMS (wildfires) ---
# Which satellite to read. NOAA-21 VIIRS was the best current source when we
# compared them (December 2026). Change it here without touching code.
FIRMS_SOURCE = get_setting("FIRMS_SOURCE", "VIIRS_NOAA21_NRT")
# west,south,east,north box covering North America (Alaska and Hawaii included)
FIRMS_AREA = get_setting("FIRMS_AREA", "-170,18,-60,72")
# Ask for 2 days so passes that arrive late around UTC midnight are not missed
FIRMS_DAY_RANGE = int(get_setting("FIRMS_DAY_RANGE", "2"))
# Satellite data only arrives a few times a day, so every 5 minutes is plenty
FIRMS_POLL_INTERVAL_SECONDS = int(get_setting("FIRMS_POLL_INTERVAL_SECONDS", "300"))
FIRMS_API_BASE_URL = get_setting("FIRMS_API_BASE_URL", "https://firms.modaps.eosdis.nasa.gov")


def firms_map_key():
    """Read the FIRMS key only when the wildfire poller needs it.

    Reading it at import time would make every other service crash when the
    key is missing, even though they never use it.
    """
    return get_setting("FIRMS_MAP_KEY")


# --- Region tagging ---
# Census cartographic boundary file for US states (downloaded, not committed)
STATE_BOUNDARY_FILE = get_setting(
    "STATE_BOUNDARY_FILE", "reference_data/cb_2024_us_state_500k.zip"
)


# --- Cluster alerts (Phase 7) ---
# A cluster = at least MIN_EVENTS events of at least MIN_HAZARD_TYPES different
# hazard types, all within RADIUS_KM of each other and WINDOW_HOURS of each other.
CLUSTER_RADIUS_KM = float(get_setting("CLUSTER_RADIUS_KM", "50"))
CLUSTER_WINDOW_HOURS = float(get_setting("CLUSTER_WINDOW_HOURS", "6"))
CLUSTER_MIN_EVENTS = int(get_setting("CLUSTER_MIN_EVENTS", "3"))
CLUSTER_MIN_HAZARD_TYPES = int(get_setting("CLUSTER_MIN_HAZARD_TYPES", "2"))
# Only events at least this severe count. 2 leaves out quakes under M2.5 (not
# felt), fire pixels under 5 MW, and alerts rated "Unknown", which on real data
# formed many meaningless clusters (approved 2026-12-22).
CLUSTER_MIN_SEVERITY = int(get_setting("CLUSTER_MIN_SEVERITY", "2"))


# --- Star schema (Phase 8) ---
# How often the loader copies changed events into fact_hazard_events
STAR_LOAD_INTERVAL_SECONDS = int(get_setting("STAR_LOAD_INTERVAL_SECONDS", "300"))


# --- Metrics (Phase 13) ---
# Every service shows its metrics on this port. They can all use the same number
# because each Docker container has its own set of ports.
METRICS_PORT = int(get_setting("METRICS_PORT", "9100"))


def postgres_connection_string():
    """Build the connection string that psycopg uses to log in to Postgres."""
    return (
        f"host={POSTGRES_HOST} port={POSTGRES_PORT} dbname={POSTGRES_DB} "
        f"user={POSTGRES_USER} password={POSTGRES_PASSWORD}"
    )
