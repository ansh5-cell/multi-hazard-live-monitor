# Common event schema and severity mapping

Approved 2026-12-20. Every source is normalized into this shape before it reaches
`hazards.normalized` and the `hazard_events` table.

| Field | Type | Meaning |
|---|---|---|
| event_id | text | `source:source_id`, e.g. `usgs:aka2026zcsyjg`. The dedup key. |
| source | text | `usgs`, `nws`, or `firms` |
| hazard_type | text | `earthquake`, `weather_alert`, `wildfire` |
| severity | 1 to 5 | Normalized with a documented mapping per source (below) |
| title | text | Human-readable summary |
| latitude, longitude | float | WGS84 degrees |
| event_time | timestamptz | When it happened. Used for all time windows. |
| updated_at | timestamptz | When the SOURCE last revised it. Decides which version is newer. |
| ingested_at | timestamptz | When OUR pipeline first saw it. Never changes after insert. |
| status | text | `active` (first version), `updated` (revised), `cancelled` (retracted) |
| region | text | US state or "Outside US" (Phase 5) |
| raw_payload | json | The original source record, unchanged |

## Earthquakes (USGS)

Feed: `summary/all_day.geojson`, polled every 60 seconds.

| Common field | USGS field | Notes |
|---|---|---|
| event_id | `id` | prefixed with `usgs:` |
| latitude / longitude | `geometry.coordinates[1]` / `[0]` | GeoJSON order is [lon, lat, depth] |
| event_time | `properties.time` | epoch milliseconds, converted to UTC |
| updated_at | `properties.updated` | epoch milliseconds, converted to UTC |
| title | `properties.title` | |
| status | `properties.status` | `deleted` becomes `cancelled`; otherwise `active` |

Severity from magnitude (USGS descriptive scale):

| Severity | Magnitude | Meaning |
|---|---|---|
| 1 | below 2.5 | usually not felt |
| 2 | 2.5 to 3.9 | minor, often felt |
| 3 | 4.0 to 4.9 | light, noticeable shaking |
| 4 | 5.0 to 5.9 | moderate, possible damage |
| 5 | 6.0 and up | strong or worse |

PAGER adjustment (`properties.alert`): `orange` raises severity to at least 4, `red`
sets it to 5. PAGER never lowers severity.

Skipped (counted, not stored): any `properties.type` other than `earthquake`, such as
`quarry blast` or `explosion`.

Invalid (sent to `hazards.dead_letter` with the reason): missing id, mag, time,
updated, or coordinates.

Observed in a real sample (2026-12-20, 204 events): magnitudes 0.15 to 5.8, 152
`automatic` and 52 `reviewed`, one event revised 23 hours after it happened.

## Known limitation

USGS removes retracted events from summary feeds instead of always marking them
`deleted`, so a retraction can show up as an event that simply stops appearing.
Detecting that would mean comparing feeds over time; it is out of scope for now.
