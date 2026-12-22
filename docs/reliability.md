# Reliability results

`python -m tools.reliability_test` sends 3,000 marked test messages into the pipeline and
breaks things while they are being processed (it waits until each batch is about a third
done, so every failure lands mid-stream): it kills the processor with `kill -9` three times,
stops Postgres for 20 seconds, and restarts Redpanda. Then it counts. The full report is
written to `reports/reliability_report.md` on every run.

## What the test found (and how it was fixed)

The first runs passed every correctness check, but after each `kill -9` the processor sat
idle for about **42 seconds** before reading again.

Why: when a consumer dies without leaving its group, the broker only notices once its
heartbeats have been missing for `session.timeout.ms` (45 seconds by default). Until then
the dead consumer still "owns" its partitions, so the restarted processor gets nothing.

Fix: `session.timeout.ms = 10000` and `heartbeat.interval.ms = 3000` in
`common/kafka_utils.py`. Time back to work after a crash went from **42 s to 7 s**.
(Another option is static group membership, `group.instance.id`, which lets a restarted
consumer take its partitions back immediately; it needs a unique id per running copy.)

The same run also caught **1 duplicate** in `hazards.normalized`: the processor was killed
after sending an event to Kafka but before committing it to Postgres, so it sent it again
after restarting. That is at-least-once delivery working as designed. The database still
ended with exactly one row per event, because every write is idempotent.

## Latest run (in the development container)

Run `1222084105` on 2026-12-22 08:42 UTC. Result: **PASS** (112 seconds in total).

Sent 3,000 messages: 2,500 test earthquakes, 200 of them with a newer version sent first, and 300 exact duplicates.

## Failures injected

| # | What we broke | Unprocessed messages at that moment | Back to work after (s) | Backlog cleared after (s) |
|---|---|---:|---:|---:|
| 1 | kill -9 the processor (1st time) | 500 | 7.2 | 16.4 |
| 2 | kill -9 the processor (2nd time) | 499 | 7.7 | 15.9 |
| 3 | stop Postgres for 20 s | 499 | 2.1 | 11.3 |
| 4 | restart Redpanda, then kill -9 the processor (3rd time) | 500 | 7.2 | 7.2 |

Back to work: seconds from the end of the failure until the first new message was
processed. Backlog cleared: until every message sent so far was processed, which
also depends on processing speed.

## Checks

| Check | Expected | Actual | Result |
|---|---:|---:|---|
| Every test event stored (none lost) | 2,500 | 2,500 | ✅ PASS |
| No event stored twice (one current row each) | 2,500 | 2,500 | ✅ PASS |
| Every message kept once in the bronze table | 3,000 | 3,000 | ✅ PASS |
| Every message counted once in the quality log | 3,000 | 3,000 | ✅ PASS |
| Out-of-order updates end on the newer version | 200 | 200 | ✅ PASS |
| Old versions arriving late are not saved as history | 2,500 | 2,500 | ✅ PASS |
| No test message dead-lettered | 0 | 0 | ✅ PASS |

## Duplicates in the hazards.normalized topic

2,500 messages about the test events reached `hazards.normalized` for 2,500 events (0 repeats).

Repeats are expected: if the processor is killed after sending to Kafka but before
committing to Postgres, it re-reads the message after restarting and sends it again.
This is at-least-once delivery. Every consumer of the topic ignores repeats (the
cluster detector's membership rows have a primary key), so the end result is still
exactly-once. The checks above prove that for the database.

