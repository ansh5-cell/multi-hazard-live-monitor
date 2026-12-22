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
| ends_at | timestamptz | When the hazard stops being in effect (added in Phase 3). NULL for earthquakes. |
| status | text | `active` (first version), `updated` (revised), `cancelled` (retracted) |
| region | text | 2-letter state code (incl. DC, PR, GU, VI, AS, MP), `Marine`, or `Outside US` |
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

## Weather alerts (NWS)

Feed: `https://api.weather.gov/alerts/active`, polled every 60 seconds with a
User-Agent containing a contact email (NWS requires it).

| Common field | NWS field | Notes |
|---|---|---|
| event_id | first alert of the chain's `id` | prefixed with `nws:`; updates inherit it (see below) |
| severity | `severity` | Extreme 5, Severe 4, Moderate 3, Minor 2, Unknown 1 |
| title | `event` + `areaDesc` | e.g. "Freeze Watch - Kofa", cut to 200 characters |
| latitude / longitude | polygon center, else average of zone centers | 98% of alerts have no geometry |
| event_time | `sent` of the FIRST alert in the chain | updates do not move the event in time |
| updated_at | `sent` of this message | later message = newer version |
| ends_at | `ends`, else `expires` | |
| status | `messageType`, VTEC action | Cancel, or VTEC CAN/EXP/UPG -> `cancelled` |

**Update chains.** NWS never edits an alert: an update is a new alert with a new id
whose `references` list points at the alert(s) it replaces, and the replaced alert
disappears from the feed. The processor keeps `nws_alert_lineage` (alert id -> our
event_id). An update whose referenced alert is known joins that event; otherwise it
starts a new one (for example when the original was sent before we started).

**Why not the VTEC code as the id?** One VTEC event is often split into many alerts,
one per group of zones (a real Freeze Watch was sent as 12 alerts at once). Using
VTEC as the id would make those 12 overwrite each other. VTEC is used as the Kafka
key instead, so a whole chain stays in one partition, in order.

**Zone locations.** Each zone is fetched once from `/zones/{type}/{id}` and its
center stored in `nws_zones`. Unknown zones (404) are cached as "no shape" and
skipped. Temporary NWS errors stop the processor without committing the offset,
so the alert is retried after restart.

Skipped: any `status` other than `Actual` (test messages, exercises).

Observed in a real sample (2026-12-21, 793 alerts): 332 updates, 775 without
geometry, 990 distinct zones, half of the alerts marine.

## Wildfires (NASA FIRMS)

Feed: FIRMS area API, CSV, `VIIRS_NOAA21_NRT` (configurable with `FIRMS_SOURCE`), box
`-170,18,-60,72` (North America), last 2 days, polled every 5 minutes. When we compared
satellites (2026-12-21), NOAA-21 returned 1,161 North American detections in a day,
MODIS 419, NOAA-20 zero worldwide, and SNPP had stopped on Nov 2.

| Common field | FIRMS field | Notes |
|---|---|---|
| event_id | built: `firms:` + satellite + time + latitude + longitude | rows have no id; coordinate text used as-is |
| severity | `frp` (fire radiative power, MW) | our own cutoffs, below |
| title | | "Fire detection, 83.27 MW (VIIRS N21)" |
| latitude / longitude | `latitude` / `longitude` | |
| event_time | `acq_date` + `acq_time` (UTC) | `acq_time` has no leading zeros: "2" means 00:02 |
| updated_at | same as event_time | detections are never revised |
| ends_at | NULL | |
| status | always `active` | |

Severity from FRP (no official scale; chosen from a real day's spread):

| Severity | FRP (MW) | Count on 2026-12-21 |
|---|---|---|
| 1 | below 5 | 526 |
| 2 | 5 to 19 | 437 |
| 3 | 20 to 49 | 140 |
| 4 | 50 to 99 | 43 |
| 5 | 100 and up | 15 |

Skipped (counted): low-confidence detections (VIIRS `l`, MODIS below 30).

Each row is one detection (a 375 m hot pixel from one satellite pass), so one real fire
usually appears as several events. Grouping them is left to cluster detection (Phase 7).

## Regions (all sources)

Tagged offline in the processor with the Census cartographic boundary file
`cb_2024_us_state_500k.zip` (1:500,000 detail, 56 states and territories) and a
geopandas spatial index:

1. NWS alert whose UGC zone codes are ALL marine (`ANZ`, `PZZ`, `PKZ`, `GMZ`, Great Lakes
   `L?Z`, ...) -> `Marine`
2. Point inside a state polygon -> that state's code
3. Otherwise -> `Outside US` (Canada, Mexico, open ocean)

Known tradeoff: a point just off the coast (a quake 2 km offshore) is `Outside US`.

## Rolling windows

`region_activity` (a view) counts events per region and hazard type whose `event_time`
is within the last 1, 6 and 24 hours. Deleted earthquakes are excluded; cancelled or
expired weather alerts still count. `region_counts` stores a snapshot of the view every
minute (one row per minute, region, and hazard type; 7 days kept).

## Data contract (Phase 6)

Checked by `processor/quality.py` (pandera) after normalizing and region tagging, before
anything is stored. An event that breaks any rule goes to `hazards.dead_letter` with every
broken rule in its `reason`, and is not stored.

| Field | Rule |
|---|---|
| event_id, title | present and not empty |
| source | one of usgs, nws, firms |
| hazard_type | one of earthquake, weather_alert, wildfire |
| severity | whole number from 1 to 5 |
| latitude / longitude | numbers in -90..90 / -180..180 |
| event_time, updated_at, ingested_at | ISO timestamp with a timezone, after 2000, at most 1 hour in the future |
| ends_at | empty, or a timestamp with a timezone that is not before event_time (may be in the future) |
| updated_at | not before event_time |
| status | one of active, updated, cancelled |
| region | a state code from the Census file, Marine, or Outside US |

Every message's outcome (inserted, updated, unchanged, skipped, dead_letter) and reason is
recorded in `quality_log`. `python -m processor.quality_report` summarizes it.
The first outcome recorded for a message is kept; after changing the rules, empty
`quality_log` before replaying if you want the report to reflect the new rules.

## Cluster alerts (Phase 7)

A cluster is at least `CLUSTER_MIN_EVENTS` (3) events of at least
`CLUSTER_MIN_HAZARD_TYPES` (2) hazard types, within `CLUSTER_RADIUS_KM` (50) and
`CLUSTER_WINDOW_HOURS` (6) of each other. All four are set in `.env`.

- Location: an event's latitude/longitude (for weather alerts, the zone or polygon center).
- Time: a weather alert counts for its whole period (issued until `ends_at`); earthquakes
  and fire detections are single moments. Two events are "close in time" if their periods
  are at most the window apart.
- Cancelled events never count, and a member that is later cancelled drops out of the count.
- Only events with severity >= `CLUSTER_MIN_SEVERITY` (2) count. Added after the first run on
  real data: quakes under M2.5 (not felt, and California records dozens a day) plus one
  large weather alert formed many meaningless clusters, one with 85 events.
- After changing any `CLUSTER_*` setting, rebuild with `sh scripts/rebuild_clusters.sh`.
- For each new event the detector: refreshes any cluster it already belongs to; otherwise
  joins the nearest cluster within the radius and time span; otherwise starts a new cluster
  if it and its neighbors meet the rule. After a cluster starts or grows, every event near
  its center and time span is added, so the result does not depend on arrival order.
- Tables: `cluster_alerts` (center, region, time span, count, hazard types, max severity,
  `closes_at`), `cluster_members` (cluster_id, event_id). View `cluster_status` adds
  `open`/`closed` (closed once `closes_at`, last event + window, has passed).

## Star schema (Phase 8)

```
                 dim_date
                    |
   dim_region -- fact_hazard_events -- dim_hazard_type
```

- **Grain:** one row per hazard event, in its latest version (Type 1: an update overwrites
  the row). Every version is in `hazard_event_history`.
- **fact_hazard_events:** keys `date_key` (UTC day, like 20261221), `region_key`,
  `hazard_type_key`; `alert_name` (NWS event name, a degenerate dimension); measures
  `severity`, `magnitude` (quakes), `fire_power_mw` (fires), `duration_hours` (alerts),
  `revision_count`, `is_cancelled`, `in_cluster`; plus `event_time`, `event_hour_utc`,
  latitude/longitude.
- **dim_date:** every day 2000-2035 with year, quarter, month, day of week, is_weekend.
- **dim_region:** 56 Census states and territories plus Marine, Outside US, Unknown, with
  full name, type, and Census region (Northeast, Midwest, South, West).
- **dim_hazard_type:** earthquake, weather_alert, wildfire with source and description.
- **Loading:** `processor/star_loader.py` every `STAR_LOAD_INTERVAL_SECONDS` (300). It
  reloads events written, or added to a cluster, since its last run (minus a 5-minute
  lookback) and saves the new mark in `star_load_state` in the same transaction.
- **Queries:** `sql/analytics/`.

## Known limitations

- Averaging zone centers is wrong for zones on both sides of the 180th meridian
  (far western Alaska). Rare.
- Large NWS zones make cluster distances approximate (the zone center can be tens of km
  from where the weather is).
- The cluster search box does not wrap around the 180th meridian (far western Alaska).
- An alert that simply expires (drops out of the feed without a Cancel message) keeps
  its last status; use `ends_at` to tell whether it is still in effect.

## Known limitation (earthquakes)

USGS removes retracted events from summary feeds instead of always marking them
`deleted`, so a retraction can show up as an event that simply stops appearing.
Detecting that would mean comparing feeds over time; it is out of scope for now.
