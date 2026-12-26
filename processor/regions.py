"""Tags each event with a region: a US state code, "Marine", or "Outside US".

Uses the Census state boundary file offline (no API calls) and a spatial index
so each lookup only checks the one or two states whose box contains the point.
"""

from pathlib import Path

import geopandas
from shapely.geometry import Point

from common.hazards import MARINE, OUTSIDE_US

# NWS marine zone codes start with these 3 letters (coastal waters, Great Lakes,
# offshore). Example: ANZ535 is the tidal Potomac River.
MARINE_UGC_PREFIXES = {
    "AMZ", "ANZ", "GMZ", "LCZ", "LEZ", "LHZ", "LMZ", "LOZ", "LSZ", "SLZ",
    "PHZ", "PKZ", "PMZ", "PSZ", "PZZ",
}


class RegionTagger:
    """Loads the state polygons once, then answers "which region is this event in?"."""

    def __init__(self, boundary_file):
        if not Path(boundary_file).exists():
            raise FileNotFoundError(
                f"State boundary file not found: {boundary_file}. Download it with:\n"
                'curl -L "https://www2.census.gov/geo/tiger/GENZ2024/shp/'
                'cb_2024_us_state_500k.zip" -o reference_data/cb_2024_us_state_500k.zip'
            )
        states = geopandas.read_file(boundary_file)
        # The Census file uses NAD83 (EPSG:4269); our coordinates are WGS84
        # (EPSG:4326). They differ by about a meter, but converting is free and
        # makes the intent explicit.
        self.states = states[["STUSPS", "geometry"]].to_crs("EPSG:4326")
        # Build the spatial index now, so the first lookup is not slow
        self.index = self.states.sindex

    def state_for_point(self, latitude, longitude):
        """Return the 2-letter state code containing the point, or None."""
        # shapely points are (x, y) = (longitude, latitude)
        point = Point(longitude, latitude)
        matches = self.index.query(point, predicate="intersects")
        if len(matches) == 0:
            return None
        # A point exactly on a border touches two states; we take the first.
        return self.states.iloc[matches[0]]["STUSPS"]

    def region_for_event(self, event):
        """Decide the region for one normalized event."""
        if event["source"] == "nws" and is_marine_alert(event["raw_payload"]):
            return MARINE
        state = self.state_for_point(event["latitude"], event["longitude"])
        if state is None:
            return OUTSIDE_US
        return state


def is_marine_alert(alert_feature):
    """True when every zone an NWS alert covers is a marine zone."""
    ugc_codes = alert_feature.get("properties", {}).get("geocode", {}).get("UGC", [])
    if not ugc_codes:
        return False
    for code in ugc_codes:
        if code[:3] not in MARINE_UGC_PREFIXES:
            return False
    return True
