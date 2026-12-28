"""The names of hazard types and regions that every service agrees on.

Kept free of heavy imports (no geopandas, no pandera), so a small service like
the API can check a state code without loading the whole mapping toolbox.
"""

HAZARD_TYPES = ["earthquake", "weather_alert", "wildfire"]

OUTSIDE_US = "Outside US"
MARINE = "Marine"

# The 56 codes in the Census state file (50 states, DC, and 5 territories)
STATE_CODES = [
    "AK", "AL", "AR", "AS", "AZ", "CA", "CO", "CT", "DC", "DE", "FL", "GA", "GU", "HI",
    "IA", "ID", "IL", "IN", "KS", "KY", "LA", "MA", "MD", "ME", "MI", "MN", "MO", "MP",
    "MS", "MT", "NC", "ND", "NE", "NH", "NJ", "NM", "NV", "NY", "OH", "OK", "OR", "PA",
    "PR", "RI", "SC", "SD", "TN", "TX", "UT", "VA", "VI", "VT", "WA", "WI", "WV", "WY",
]
REGIONS = STATE_CODES + [MARINE, OUTSIDE_US]
