# Multi-Hazard Live Monitor

A streaming data platform that ingests three live public hazard feeds (USGS earthquakes,
National Weather Service alerts, and NASA FIRMS wildfires), normalizes them into one schema,
cleans and enriches them, stores them in a Postgres warehouse, and shows a live map and alerts.

> **Status:** Phase 10 of 11 complete. Live USGS earthquakes, NWS weather alerts, and NASA
> FIRMS wildfire detections flow through Redpanda to a processor that normalizes them,
> checks every event against a data contract (bad ones go to a dead-letter topic with the
> reason), deduplicates them, follows alert update and cancellation chains, keeps revision
> history, tags each with its US state, and stores them in Postgres. Rolling 1h / 6h / 24h
> counts per region, a data quality report, and cluster alerts (several hazard types close
> together in place and time) sit on top, and a star schema (`fact_hazard_events` with date,
> region, and hazard type dimensions) is loaded every 5 minutes for analytics SQL.
> A Streamlit dashboard at http://localhost:8501 shows it all live: map, clusters, trends, and data quality.
> A reliability test kills the processor, stops Postgres, and restarts Redpanda mid-stream, then proves
> 0 events lost and 0 stored twice ([results](docs/reliability.md)).

## Architecture (so far)

```
USGS feed   ─► usgs-poller  ─► raw.earthquakes    ─┐                ┌─► hazards.normalized ─► cluster-detector
NWS alerts  ─► nws-poller   ─► raw.weather_alerts ─┼─► processor ────┤                                │
FIRMS fires ─► firms-poller ─► raw.wildfires      ─┘       │         └─► hazards.dead_letter          │
(polled every 60s / 60s / 5 min)                           ▼                                          ▼
        Postgres: raw_events (bronze), hazard_events (one row per event),
                  hazard_event_history (every version),
                  nws_alert_lineage (alert chains), nws_zones (zone centers),
                  region_activity view (1h/6h/24h) ◄── region-counts snapshots every minute
                  quality_log (outcome of every message) ──► quality_report.md
                  cluster_alerts + cluster_members ◄──────────────────────────────────────────────────┘
                  star schema: fact_hazard_events + dim_date, dim_region, dim_hazard_type ◄── star-loader every 5 min
                         │
                         └──► dashboard (Streamlit, http://localhost:8501): live map, clusters, trends, quality
```

Planned end state:

```
USGS poller ──► raw.earthquakes    ─┐
NWS poller  ──► raw.weather_alerts ─┼─► processor ──► hazards.normalized ──► Postgres ──► Streamlit
FIRMS poller──► raw.wildfires      ─┘       └──────► hazards.dead_letter (invalid events)
```

## What runs in Docker

| Service | What it is | How to reach it from your Mac |
|---|---|---|
| `redpanda` | Kafka-compatible message broker | `localhost:19092` |
| `create-topics` | One-shot helper that creates our topics, then exits | (no port) |
| `console` | Web UI to browse topics and messages | http://localhost:8080 |
| `postgres` | The warehouse database | `localhost:5433` |
| `usgs-poller` | Fetches USGS earthquakes every 60 seconds | `docker compose logs -f usgs-poller` |
| `nws-poller` | Fetches active NWS weather alerts every 60 seconds | `docker compose logs -f nws-poller` |
| `firms-poller` | Fetches NASA satellite fire detections every 5 minutes | `docker compose logs -f firms-poller` |
| `cluster-detector` | Reads `hazards.normalized` and raises alerts when 3+ events (severity 2+) of 2+ hazard types are within 50 km and 6 h | `docker compose logs -f cluster-detector` |
| `dashboard` | Streamlit dashboard: live map, cluster alerts, trends, data quality | http://localhost:8501 |
| `star-loader` | Copies new or changed events into the star schema every 5 minutes | `docker compose logs -f star-loader` |
| `region-counts` | Saves a snapshot of 1h / 6h / 24h counts per region every minute | `docker compose logs -f region-counts` |
| `processor` | Normalizes, dedups, upserts, publishes | `docker compose logs -f processor` |

## Topics

| Topic | Purpose |
|---|---|
| `hello.world` | Phase 1 smoke test |
| `raw.earthquakes`, `raw.weather_alerts`, `raw.wildfires` | Raw JSON exactly as each source sent it |
| `hazards.normalized` | Clean events in the common schema |
| `hazards.dead_letter` | Events that failed validation, with the reason |

Each topic has 3 partitions and 1 replica (one broker on a laptop). Automatic topic creation
is turned off so a typo in a topic name fails loudly.

## Running it

Prerequisites: Docker Desktop, Python 3.11+, a free NASA FIRMS MAP_KEY
(https://firms.modaps.eosdis.nasa.gov/api/map_key/), and an email for the NWS User-Agent.
Put both in `.env`. Also download the Census state boundaries (git-ignored, about 3 MB):

```bash
curl -L "https://www2.census.gov/geo/tiger/GENZ2024/shp/cb_2024_us_state_500k.zip" -o reference_data/cb_2024_us_state_500k.zip
```

```bash
# 1. One-time setup
cp .env.example .env                 # then edit .env if you want a different password
python3 -m venv .venv                # create an isolated Python environment
source .venv/bin/activate            # activate it (do this in every new Terminal window)
pip install -r requirements.txt

# 2. Start the infrastructure
docker compose up -d --build         # --build rebuilds our Python image after code changes
docker compose ps                    # redpanda and postgres should say "healthy"

# 3. Open the dashboard in your browser: http://localhost:8501

# 3b. Or watch events flow in (Ctrl + C stops watching, not the services)
docker compose logs -f usgs-poller nws-poller firms-poller processor

# 4. Most active regions right now
docker exec postgres psql -U hazards -d hazards -c "select * from region_activity order by events_24h desc limit 10"

# 5. Data quality report for the last 24 hours (also saved to reports/quality_report.md)
python -m processor.quality_report

# 6. Cluster alerts (may be empty on a quiet day)
docker exec postgres psql -U hazards -d hazards -c "select cluster_id, status, region, event_count, hazard_types, first_event_time from cluster_status order by last_event_time desc limit 10"

# 7. Analytics on the star schema (any file in sql/analytics/)
docker exec -i postgres psql -U hazards -d hazards < sql/analytics/05_fires_by_census_region.sql

# 8. Reliability test: crash things on purpose and count (about 2 to 4 minutes)
python -m tools.reliability_test

# 9. Run the tests (the database tests need the containers running)
pytest
```

Stop everything with `docker compose down`. Add `-v` to also delete all stored data.

## Project layout

```
common/       shared settings and Kafka helpers
producers/    one poller per data source (Phase 1: hello_producer.py)
processor/    the consumer that normalizes, validates, dedups, enriches
db/init/      SQL that Postgres runs the first time it starts
scripts/      helper scripts (topic creation, cluster rebuild)
sql/analytics/  example analytics queries on the star schema
dashboard/    the Streamlit dashboard (app.py) and the queries it runs
tools/        the reliability test
docs/         concepts, schema, severity mapping, design decisions
samples/      real API responses saved for inspection
reference_data/  downloaded Census boundary files (git-ignored)
reports/      generated quality reports (git-ignored)
tests/        pytest tests
```

## Design decisions so far

- **Redpanda instead of Apache Kafka:** same Kafka protocol and client libraries, but a single
  container with no ZooKeeper, which is simpler to run on a laptop.
- **Manual offset commits:** the consumer commits its position only after a message is saved
  to Postgres, so a crash can cause a re-read but never a skipped message (at-least-once).
- **Idempotent writes:** `ON CONFLICT DO NOTHING` on a primary key makes re-reads harmless.
  At-least-once delivery plus idempotent writes gives effectively-once results.
- **Upsert with a version check:** one row per event; an update applies only if the
  source's `updated_at` is newer, so duplicates and late out-of-order versions are ignored.
- **Raw + current + history in one transaction:** raw data is kept for reprocessing,
  current state is easy to query, and every revision is preserved.
- **Poll the past-day feed, publish only changes:** catches late revisions and recovers
  from downtime on its own, without flooding the raw topic.
- **NWS update chains via `references`, not VTEC:** one VTEC event is split into many
  zone segments, so VTEC is only the Kafka key (keeps a chain ordered in one partition).
- **Zone centers cached in Postgres:** 98% of alerts have no coordinates; each zone is
  fetched from the NWS API once.
- **FIRMS ids built from satellite + time + position:** the CSV has no id, so a natural key
  makes repeated downloads dedup cleanly.
- **Regions tagged offline** with Census boundaries and a spatial index, not a geocoding API.
- **Rolling windows as a SQL view on event_time:** always correct for late data, no
  watermark logic; a snapshot table keeps history for charts.
- **A data contract with pandera:** every normalized event is checked (required fields,
  allowed values, coordinate and severity ranges, sensible timestamps, valid region) before
  it is stored. All broken rules are collected into one dead-letter reason.
- **Quality log keyed by Kafka position:** one row per message, written in the same
  transaction as the event, so replays after a crash never double-count the report.
- **Cluster detection as a separate consumer:** it reads `hazards.normalized` with its own
  consumer group, so a bug there can never stop events from being stored. A new event joins
  a nearby cluster instead of raising a second alert, membership rows make replays harmless,
  and windows use each event's own time so late arrivals still join the right cluster.
  Only severity 2+ events count: the first run on real data showed unfelt micro-quakes
  plus one big weather alert producing dozens of meaningless clusters.
- **Star schema for analytics:** one fact row per event (latest version; every version is
  in the history table), with date, region, and hazard type dimensions and surrogate keys.
  Loaded incrementally with a high-water mark plus a 5-minute lookback, as upserts, so
  re-running a load is harmless and nothing committed late is missed.
- **Dashboard reads the live tables, read-only:** it never touches Kafka or writes to
  Postgres. Query results are cached for 60 seconds and each page refreshes itself, so many
  browser tabs do not mean many database queries.
- **Proven, not assumed:** the reliability test injects crashes and counts the results. It
  found a 42-second stall after every crash (the default consumer session timeout); lowering
  it to 10 seconds brought recovery to about 7 seconds. See [docs/reliability.md](docs/reliability.md).
- **Idempotent producer (`acks=all`, `enable.idempotence=true`):** retries after a network
  hiccup do not create duplicate messages in the topic.

See [docs/schema.md](docs/schema.md) for the common schema and severity mapping, and
[docs/concepts.md](docs/concepts.md) for plain-English explanations of each concept.
