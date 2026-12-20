# Multi-Hazard Live Monitor

A streaming data platform that ingests three live public hazard feeds (USGS earthquakes,
National Weather Service alerts, and NASA FIRMS wildfires), normalizes them into one schema,
cleans and enriches them, stores them in a Postgres warehouse, and shows a live map and alerts.

> **Status:** Phase 2 of 11 complete. Live USGS earthquakes flow from a poller through
> Redpanda to a processor that normalizes them, deduplicates them, tracks revisions, and
> stores them in Postgres.

## Architecture (so far)

```
USGS feed ──► usgs-poller ──► raw.earthquakes ──► processor ──► hazards.normalized
 (every 60s)   (publishes new           │            │  └──────► hazards.dead_letter
               or revised only)         │            ▼
                                        │        Postgres: raw_events (bronze)
                                        │                  hazard_events (one row per event)
                                        │                  hazard_event_history (every version)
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

Prerequisites: Docker Desktop and Python 3.11+.

```bash
# 1. One-time setup
cp .env.example .env                 # then edit .env if you want a different password
python3 -m venv .venv                # create an isolated Python environment
source .venv/bin/activate            # activate it (do this in every new Terminal window)
pip install -r requirements.txt

# 2. Start the infrastructure
docker compose up -d --build         # --build rebuilds our Python image after code changes
docker compose ps                    # redpanda and postgres should say "healthy"

# 3. Watch earthquakes flow in (Ctrl + C stops watching, not the services)
docker compose logs -f usgs-poller processor

# 4. Run the tests (the database tests need the containers running)
pytest
```

Stop everything with `docker compose down`. Add `-v` to also delete all stored data.

## Project layout

```
common/       shared settings and Kafka helpers
producers/    one poller per data source (Phase 1: hello_producer.py)
processor/    the consumer that normalizes, validates, dedups, enriches
db/init/      SQL that Postgres runs the first time it starts
scripts/      helper scripts (topic creation)
docs/         concepts, schema, severity mapping, design decisions
samples/      real API responses saved for inspection
reference_data/  downloaded Census boundary files (git-ignored)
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
- **Idempotent producer (`acks=all`, `enable.idempotence=true`):** retries after a network
  hiccup do not create duplicate messages in the topic.

See [docs/schema.md](docs/schema.md) for the common schema and severity mapping, and
[docs/concepts.md](docs/concepts.md) for plain-English explanations of each concept.
