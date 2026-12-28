# Design decisions

Each choice, and why it was made. Plain-English background for every term is in
[concepts.md](concepts.md).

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
- **The API is a separate, read-only service:** Postgres itself refuses writes on its
  connections and cancels any query over 5 seconds, so a bug or a slow request cannot damage
  the data or hold up the pipeline.
- **Cursor pages instead of page numbers:** new events arrive at the top of the list all the
  time, which would shift numbered pages and repeat events. A cursor marks an exact spot. It
  uses time plus id, because fires from one satellite pass share the same time.
- **Unknown states are an error, not an empty list:** an empty answer to a typo would look
  like "nothing is happening there".
- **Lag comes from the broker, not the consumer:** a dead consumer cannot report how far
  behind it is. Redpanda measures it, so the number keeps growing when the processor is down.
- **Metrics can never stop the pipeline:** if a service cannot open its metrics port, it
  prints a warning and keeps working.
- **Quality log and metrics both count outcomes, on purpose:** the quality log is exact and
  permanent (same transaction as the event). Metrics are live and cheap, but start from 0
  when a service restarts, so they are for speed and trends, not for exact totals.
- **Every alert has a waiting time or a long window:** pollers resend their whole feed after a
  restart, so the lag jumps and falls by itself. An alert that fires for harmless blips gets
  ignored, and then nobody reacts to the real one.
- **Alert rules are tested like code:** `monitoring/alerts_test.yml` plays invented numbers
  through the rules and checks when each one fires and when it stays quiet. GitHub Actions
  runs it on every push.
- **Alerts are proven with a drill:** the rule tests use invented numbers, so the drill also
  stops the real processor and times the real alerts. See [alert_drill.md](alert_drill.md).
- **Alert rules live in Prometheus, charts in Grafana, both as files:** alerts keep working if
  Grafana is down, and anyone who clones the repo gets the same setup without clicking.
- **Proven, not assumed:** the reliability test injects crashes and counts the results. It
  found a 42-second stall after every crash (the default consumer session timeout); lowering
  it to 10 seconds brought recovery to about 7 seconds. See [reliability.md](reliability.md).
- **Idempotent producer (`acks=all`, `enable.idempotence=true`):** retries after a network
  hiccup do not create duplicate messages in the topic.
