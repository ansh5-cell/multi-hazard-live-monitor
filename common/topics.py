"""Topic names in one place, so a typo is caught by Python instead of silently
sending messages to the wrong topic."""

RAW_EARTHQUAKES = "raw.earthquakes"
RAW_WEATHER_ALERTS = "raw.weather_alerts"
RAW_WILDFIRES = "raw.wildfires"
HAZARDS_NORMALIZED = "hazards.normalized"
HAZARDS_DEAD_LETTER = "hazards.dead_letter"
