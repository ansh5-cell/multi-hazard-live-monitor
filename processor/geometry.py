"""Small geometry helpers built on shapely."""

from shapely.geometry import shape


def center_of(geojson_geometry):
    """Return (latitude, longitude) of the center of a GeoJSON Polygon or MultiPolygon.

    shapely works in (x, y) = (longitude, latitude), like GeoJSON, so we swap
    the order on the way out to match the rest of our code.
    """
    center = shape(geojson_geometry).centroid
    return center.y, center.x


def average_point(points):
    """Average a list of (latitude, longitude) points.

    Simple averaging is fine for the small, neighboring zones of one alert.
    Known limitation: it would be wrong for zones on both sides of the
    180th meridian (far western Alaska), which is rare.
    """
    latitude = sum(point[0] for point in points) / len(points)
    longitude = sum(point[1] for point in points) / len(points)
    return latitude, longitude
