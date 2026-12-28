# 5-minute demo script

For a live interview, a screen share, or a recorded video. Start everything about 10
minutes before so the dashboard has fresh data: `docker compose up -d`.

Have these open in tabs: the dashboard (http://localhost:8501), the Redpanda console
(http://localhost:8080), a terminal in the project folder, and the GitHub repo.

## 0:00 to 0:30: The one-sentence pitch

> "This is a real-time pipeline that streams earthquakes, weather alerts, and satellite fire
> detections from three government APIs, cleans and combines them into one warehouse, and
> flags places where different hazards happen at the same time."

## 0:30 to 1:30: The live map

- **Show:** the Live map tab with "Last 24 hours".
- **Say:** "Brown is earthquakes, blue is weather alerts, red is fires. These are live:
  the pollers check every minute, and this page refreshes itself."
- **Point at:** the earthquakes tracing the California faults and Alaska, and the fire
  clusters in the Southeast. "Seeing real geography appear is a good sign the coordinates
  are handled correctly, and earthquake feeds put longitude first, which is an easy bug."
- **Do:** set Minimum severity to 3. "Each source has its own scale: magnitude, fire power
  in megawatts, NWS severity words. I mapped them all to one 1 to 5 scale so they can be
  compared and filtered together."
- **Do:** hover over a weather alert. "98% of alerts come with no coordinates, only zone
  codes. The processor looks up each zone once and caches its center in Postgres."

## 1:30 to 2:30: The pipeline

- **Show:** the architecture diagram in the README, then the Redpanda console's topic list.
- **Say:** "Three pollers write raw JSON to three topics. One processor normalizes, validates,
  deduplicates, and tags each event with its state, then writes to Postgres and to a clean
  topic. A separate service reads that clean topic to detect clusters."
- **Key line:** "The processor only moves its Kafka bookmark after the database commit. So
  a crash can make it re-read a message, but never skip one, and because every write is
  idempotent, re-reading changes nothing."

## 2:30 to 3:30: Proof that it is reliable

- **Show:** `docs/reliability.md` (or run `python -m tools.reliability_test` live; it takes
  about 2 minutes).
- **Say:** "I didn't want to just claim it's reliable, so I wrote a chaos test. It sends
  3,000 marked messages, including duplicates and updates in the wrong order, and while
  they are being processed it kill -9s the processor three times, takes the database down
  for 20 seconds, and restarts the broker. Then it counts: 2,500 events, exactly 2,500
  stored, none twice."
- **The story:** "The first run passed but showed a 42-second stall after every crash.
  That's Kafka's default consumer session timeout: the broker waits 45 seconds before it
  decides a consumer is dead. I lowered it to 10 seconds and recovery dropped to 7."

## 3:30 to 4:15: Data quality and clusters

- **Show:** the Data quality tab. "Every event is checked against a data contract written
  with pandera. Failures go to a dead-letter topic with every broken rule listed. This tab
  shows the pass rate per source and whether each feed is still delivering."
- **Show:** the Cluster alerts tab. "A cluster is 3 or more events of at least 2 hazard
  types within 50 km and 6 hours, like fires under a wind warning. My first version found
  56 clusters in minutes, mostly earthquakes too small to feel. A rule can be right on
  test data and noisy on real data, so I added a minimum severity, which brought it down
  to about 24 meaningful ones."

## If someone asks "how would you know if it broke at 3 AM?"

- **Show:** the health page at http://localhost:3000.
- **Do:** `docker compose stop processor`, then keep talking. The alert fires after about a
  minute and a half. Bring it back with `docker compose start processor`.
- **Say:** "Every service reports numbers about itself, and Prometheus collects them. A dead
  service can't report that it's dead, so Prometheus notices when it stops answering, and the
  broker keeps measuring how many messages are waiting. I timed it with a drill: 86 seconds
  from stopping the processor to the alert, and none of the 500 test events were lost."
- **Be honest:** "Alerts show on this page. On a real team I'd also send them to a phone."

## 4:15 to 5:00: Analytics and wrap-up

- **Run:** `docker exec -i postgres psql -U hazards -d hazards < sql/analytics/02_top_states_for_severe_events.sql`
- **Say:** "For analysis, a loader copies events into a star schema every 5 minutes: one
  fact table and date, region, and hazard type dimensions. By count, fires dominate the
  South, but for severe events it's weather warnings in Arizona and California. Same
  data, different question."
- **Close:** "Everything starts with one docker compose command, and GitHub Actions runs
  242 tests on every push against a real Postgres."
