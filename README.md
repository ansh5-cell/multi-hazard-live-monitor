# Multi-Hazard Live Monitor

[![tests](https://github.com/ansh5-cell/multi-hazard-live-monitor/actions/workflows/tests.yml/badge.svg)](https://github.com/ansh5-cell/multi-hazard-live-monitor/actions/workflows/tests.yml)

A real-time data platform that streams **earthquakes** (USGS), **weather alerts** (National
Weather Service), and **satellite wildfire detections** (NASA FIRMS) through Kafka-compatible
Redpanda. It cleans, deduplicates, validates, and enriches every event, stores it in a
Postgres warehouse, flags places where different hazards pile up at once, and shows it all
on a live map.

![Live dashboard: earthquakes (brown), weather alerts (blue), and fires (red) across North America](docs/images/dashboard_map.jpg)

*The live map: about 2,200 events from one day. Fires cluster in the Southeast (winter farm
and forest burns), earthquakes trace the California faults and the Alaska arc, and weather
alerts line both coasts.*

## What it does

- **Ingests 3 live public feeds** with Python pollers that only publish new or changed items.
- **Normalizes 3 very different formats** (GeoJSON, CAP alerts, satellite CSV) into one
  event schema with a shared 1 to 5 severity scale.
- **Handles real-world messiness:** duplicates, revisions, out-of-order and late updates,
  alert update and cancellation chains, and alerts with no coordinates at all.
- **Validates every event** against a data contract. Bad events go to a dead-letter topic
  with every broken rule listed, and a quality report tracks pass rates and feed freshness.
- **Tags each event with its US state** offline, using Census boundaries and a spatial index.
- **Counts activity in rolling 1h / 6h / 24h windows** per region, by event time.
- **Raises cluster alerts** when 3+ events of 2+ hazard types happen within 50 km and 6 hours.
- **Loads a star schema** for analytics SQL, incrementally, every 5 minutes.
- **Shows a live Streamlit dashboard:** map, cluster alerts, trends, and data quality.
- **Serves the data through a REST API,** so other programs can use it, not only the dashboard.
- **Reports its own health:** every service publishes metrics (consumer lag, processing speed,
  dead letters, failed polls) that Prometheus collects and Grafana draws, and five alerts
  say when something needs fixing.
- **Proves its reliability:** a chaos test crashes parts of the system mid-stream and counts,
  and an alert drill times how fast a failure is noticed.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        USGS[USGS earthquakes]
        NWS[NWS weather alerts]
        FIRMS[NASA FIRMS fires]
    end
    subgraph Redpanda["Redpanda (Kafka API)"]
        RQ[raw.earthquakes]
        RW[raw.weather_alerts]
        RF[raw.wildfires]
        N[hazards.normalized]
        DLQ[hazards.dead_letter]
    end
    USGS --> P1[usgs-poller] --> RQ
    NWS --> P2[nws-poller] --> RW
    FIRMS --> P3[firms-poller] --> RF
    RQ & RW & RF --> PROC[processor<br/>normalize, validate,<br/>dedup, tag region]
    PROC --> N
    PROC --> DLQ
    PROC --> PG[(Postgres<br/>bronze, current state,<br/>history, quality log)]
    N --> CD[cluster-detector] --> PG
    PG --> RC[region-counts<br/>every minute] --> PG
    PG --> SL[star-loader<br/>every 5 min] --> STAR[(star schema<br/>fact + 3 dimensions)]
    PG --> DASH[Streamlit dashboard<br/>localhost:8501]
    PG --> API[REST API<br/>localhost:8000]
    PROM[Prometheus<br/>localhost:9090] -. reads metrics from<br/>every service .-> PROC
    PROM -. consumer lag .-> Redpanda
    PROM --> GRAF[Grafana<br/>localhost:3000]
```

Fourteen Docker services start with one command. Each topic has 3 partitions.

## Hard problems, and how they were solved

| Problem | Solution | Proof |
|---|---|---|
| A crash between steps must not lose or double-count anything | Manual offset commits **after** the database commit, idempotent upserts, and bronze/quality rows keyed by Kafka position | Reliability test: 3 × `kill -9`, Postgres down 20 s, broker restart → **2,500 / 2,500 events stored, 0 stored twice** ([report](docs/reliability.md)) |
| Sources revise events, and versions can arrive out of order | Upsert only if the source's `updated_at` is newer; every version goes to a history table | 200 deliberately reordered updates all ended on the newer version |
| 98% of weather alerts have no coordinates | Locate each alert from its forecast zones, with zone centers cached in Postgres | Every stored alert has a location |
| One weather event is split into many alert messages | Follow the CAP `references` chain to one event; key Kafka messages by VTEC so a chain stays in order | Alert → Update → Cancel ends as one row with revision 3 |
| Satellite fire rows have no id | A natural key from satellite + time + position | Replaying the same 1,161 detections a second time inserted 0 new rows |
| Bad data must never reach the warehouse | A pandera data contract (13 field rules, 2 cross-field rules); all failures are collected into one dead-letter reason | Quality report: 100% pass rate across all three live sources |
| Late events must count in the right time window | Windows computed by **event time** from a SQL view, so there is no watermark to miss | A fire delivered 3 hours late still lands in the right hour and the right cluster |
| A rule that works on test data can be noisy on real data | The first cluster run found 56 clusters, mostly from unfelt micro-quakes; added a minimum-severity setting | 56 noisy clusters → about 24 meaningful ones |
| Recovery after a crash took 42 seconds | Found by the reliability test (Kafka's default consumer session timeout is 45 s); lowered it to 10 s | Back to work after a crash: **42 s → 7 s** |
| A dead service cannot report that it is dead | Prometheus visits every service, and Redpanda itself measures how many messages are waiting | Alert drill: processor stopped → **"service down" alert after 86 s**, recovered 30 s after the restart, 0 of 500 events lost ([report](docs/alert_drill.md)) |

## Quickstart

You need Docker Desktop, Python 3.11+, a free [NASA FIRMS MAP_KEY](https://firms.modaps.eosdis.nasa.gov/api/map_key/),
and an email address for the NWS User-Agent.

```bash
# 1. Settings (then put your MAP_KEY and email in .env; .env is never committed)
cp .env.example .env

# 2. US state boundaries for region tagging (about 3 MB, not committed)
curl -L "https://www2.census.gov/geo/tiger/GENZ2024/shp/cb_2024_us_state_500k.zip" -o reference_data/cb_2024_us_state_500k.zip

# 3. Start everything
docker compose up -d --build
```

Then open **http://localhost:8501** for the dashboard, http://localhost:8000/docs for the API,
http://localhost:3000 for the system's health, and http://localhost:8080 for the Redpanda console. Stop everything with `docker compose down`, and add `-v` to also delete
all stored data.

### Using the API

Every endpoint can be tried in the browser at http://localhost:8000/docs, or from a terminal:

```bash
curl "http://localhost:8000/events?state=CA&min_severity=3"
```

| Endpoint | What it returns |
|---|---|
| `/events` | Current events, newest first. Filters: `state`, `hazard_type`, `min_severity`, `hours`. Long lists come in pages: send `next_cursor` back as `cursor` |
| `/events/{event_id}` | One event with every version of it |
| `/clusters/active` | Multi-hazard clusters that are still open |
| `/regions/activity` | Events per region in the last 1, 6 and 24 hours |
| `/health` | Whether the API can reach the database |

The API is read-only and has no login, so Docker only lets this computer reach it.

### Checking the system's health

Open **http://localhost:3000**. The top row should be all zeros, apart from the number of
messages processed.

![Pipeline health page while the processor is stopped: one service down, and the messages waiting climbed and cleared after an earlier stop](docs/images/pipeline_health.jpg)

*A test with made-up feeds. The processor was stopped, restarted, and stopped again.*

Five alerts watch the system. They are defined in [monitoring/alerts.yml](monitoring/alerts.yml):

| Alert | Fires when |
|---|---|
| `ServiceDown` | A service has not answered for 1 minute |
| `ConsumerLagHigh` | Over 100 messages have been waiting for 3 minutes |
| `TaskStalled` | A repeating task, such as a poller, has not worked for 15 minutes |
| `FeedNeverAnswered` | A feed has not worked once in the 10 minutes since its poller started |
| `TooManyDeadLetters` | Over 5% of a source's messages, and at least about 5, were rejected in 15 minutes |

Alerts appear on the Grafana page and at http://localhost:9090/alerts. Nothing is sent by
email or chat.

To look deeper, open http://localhost:9090/targets to see whether each service is up. On the Query page
(http://localhost:9090/query), try these:

| Query | What it tells you |
|---|---|
| `up` | 1 for each service that answers, 0 for each one that does not |
| `redpanda_kafka_consumer_group_lag_sum` | Messages waiting for each consumer |
| `sum by (source) (rate(hazard_messages_processed_total[5m]))` | Messages processed per second, per source |
| `histogram_quantile(0.95, sum by (le) (rate(hazard_message_processing_seconds_bucket[5m])))` | 95% of messages were processed within this many seconds |
| `sum by (source) (increase(hazard_messages_processed_total{outcome="dead_letter"}[1h]))` | Dead letters in the last hour |
| `time() - hazard_last_success_timestamp_seconds` | Seconds since each repeating task last worked |

### More things to run

```bash
python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt

pytest                                    # 242 tests (database tests need the containers running)
python -m processor.quality_report        # data quality report for the last 24 hours
python -m tools.reliability_test          # crash things on purpose and count (about 2 minutes)
python -m tools.alert_drill               # stop the processor and time the alerts (about 5 minutes)
docker exec -i postgres psql -U hazards -d hazards < sql/analytics/05_fires_by_census_region.sql
sh scripts/rebuild_clusters.sh            # re-run cluster detection after changing CLUSTER_* settings
```

## Services

| Service | What it does |
|---|---|
| `redpanda` | Kafka-compatible message broker (`localhost:19092`) |
| `console` | Web UI for browsing topics and messages (http://localhost:8080) |
| `postgres` | The warehouse (`localhost:5433`) |
| `usgs-poller`, `nws-poller`, `firms-poller` | Fetch each source (every 60 s, 60 s, and 5 min) and publish new or changed items |
| `processor` | Normalizes, validates, deduplicates, tags regions, and stores events |
| `cluster-detector` | Reads `hazards.normalized` and raises multi-hazard cluster alerts |
| `region-counts` | Saves 1h / 6h / 24h counts per region every minute |
| `star-loader` | Incrementally loads the star schema every 5 minutes |
| `dashboard` | Streamlit dashboard (http://localhost:8501) |
| `api` | Read-only REST API (http://localhost:8000/docs) |
| `prometheus` | Collects every service's metrics every 15 seconds (http://localhost:9090) |
| `grafana` | Health page with charts and alerts (http://localhost:3000) |
| `create-topics` | One-shot helper that creates the topics and exits |

## Tech stack

Python 3.14 · Redpanda (Kafka API) via `confluent-kafka` · PostgreSQL 18 via `psycopg` ·
pandera (data contract) · geopandas + shapely (spatial) · Streamlit + pydeck (dashboard) ·
FastAPI (REST API) · Prometheus (metrics, alerts) · Grafana (charts) · Docker Compose · pytest · GitHub Actions

## Project layout

```
common/          settings and Kafka helpers shared by every service
producers/       one poller per data source
processor/       normalize, validate, dedup, regions, clusters, quality report, star loader
dashboard/       the Streamlit app and the queries it runs
api/             the REST API: endpoints, queries, and response shapes
monitoring/      what Prometheus collects, the alert rules and their tests, the Grafana page
db/init/         the warehouse schema, one SQL file per phase
sql/analytics/   example analytics queries on the star schema
tools/           the reliability (chaos) test and the alert drill
scripts/         topic creation and cluster rebuild
samples/         real API responses saved while designing the schema
tests/           pytest tests, with fixtures from real API responses
docs/            design decisions, schema, concepts, reliability, demo script
```

## Documentation

- [Design decisions](docs/design_decisions.md): every choice, and why it was made
- [Schema and severity mapping](docs/schema.md): the common event schema, per-source
  field mappings, data contract, clusters, and star schema
- [Concepts](docs/concepts.md): plain-English explanations of every idea, phase by phase
- [Reliability results](docs/reliability.md): the chaos test and what it found
- [Alert drill results](docs/alert_drill.md): how fast a failure is noticed
- [Demo script](docs/demo_script.md): a 5-minute walkthrough

## Known limitations

- Weather alerts are drawn at the center of their zones, which can be tens of km from the
  weather in a large zone.
- Runs on one broker with one replica per topic: fine on a laptop, not highly available.
- Rolling windows are recomputed on every query. That's trivial at a few thousand events a
  day; at millions it would need incremental counts (for example Flink or Spark).
- USGS sometimes removes a retracted earthquake from its feed instead of marking it deleted,
  so the retraction is not seen.
- Satellite fire detections include some industrial heat sources (for example gas flares).

## Built by

Ansh Codavalli, University of Illinois Urbana-Champaign. Released under the [MIT License](LICENSE).
