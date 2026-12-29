# Concepts glossary

Plain-English explanations of every concept the project uses, added phase by phase.
Useful for interview prep: you should be able to explain each one in two sentences.

## Phase 1: Infrastructure and messaging

**Image and container.** An image is a packaged recipe for a program (Postgres, Redpanda).
A container is a running copy of an image, isolated from your Mac and from other containers.

**Docker Compose.** A YAML file (`docker-compose.yml`) that lists several containers, their
settings, and how they depend on each other, so one command (`docker compose up`) starts them all.

**Volume.** Storage managed by Docker that survives when a container is removed. Our Postgres
and Redpanda data live in volumes, so `docker compose down` keeps the data.

**Broker.** The server that stores messages and hands them to readers. Redpanda is our broker.
It speaks the Kafka protocol, so any Kafka client library works with it.

**Topic.** A named, append-only log of messages, like a table that you can only add rows to.
Example: `raw.earthquakes`.

**Partition.** A topic is split into partitions so work can be spread out. Each partition is
its own ordered log. Order is guaranteed *within* a partition, not across partitions.

**Key.** Each message can carry a key. Messages with the same key always go to the same
partition, so all updates for one earthquake stay in order. That is why we will key messages
by event id.

**Offset.** A message's position number inside its partition (0, 1, 2, ...). It never changes.

**Producer.** A program that writes messages to a topic. `acks=all` means it waits for the broker
to store the message safely. `enable.idempotence` means retries never create duplicates.

**Consumer and consumer group.** A consumer reads messages. Consumers that share a `group.id`
split the partitions between them, and each partition is read by exactly one member of the group.

**Committed offset.** The bookmark a consumer group saves for each partition, meaning "I have
finished everything before this point." After a restart, reading resumes from the bookmark.
We commit manually, *after* saving to Postgres, so a crash never skips a message.

**At-least-once plus idempotent writes.** Committing after processing means a crash may cause a
message to be processed twice. Making the write idempotent (a primary key plus `ON CONFLICT`)
makes the second time harmless. Together they give effectively-once results.

**Listeners and advertised addresses.** Redpanda listens on `redpanda:9092` for other containers
and on `localhost:19092` for programs on your Mac. It has to tell each client the right address
to connect back to, which is why the Compose file has two listener entries.

## Phase 2: Earthquakes end to end

**Polling.** USGS does not push data to us, so the poller asks every 60 seconds. It
remembers each event's `updated` time and only publishes events that are new or revised.

**Envelope.** The poller wraps each raw record as `{source, fetched_at, payload}`, so we
know where and when it came from without changing the original record.

**Normalization.** Converting each source's own format into one common schema, so
everything downstream (storage, windows, map) only needs to understand one shape.

**Bronze / raw layer.** The `raw_events` table stores every message exactly as it
arrived. If a bug is found in the normalizer, the raw data is still there to reprocess.

**Upsert.** "Insert, or update if it already exists." In Postgres:
`INSERT ... ON CONFLICT (event_id) DO UPDATE`. One row per real-world event, no matter
how many times it arrives.

**Version check (handling out-of-order updates).** The update only happens
`WHERE new.updated_at > stored.updated_at`. A duplicate or an OLD version that arrives
late is ignored, so the newest version always wins regardless of arrival order.

**Change history.** Every accepted version is also written to `hazard_event_history`,
so you can see that a quake went from M 3.5 to M 4.2.

**Transaction.** The raw row, the current row, and the history row are saved together or
not at all. A crash halfway leaves nothing half-written.

**Processing order for crash safety.** produce to Kafka, flush, commit the database,
and only then commit the Kafka offset. A crash at any point means the message is read
again, and the upsert makes re-reading harmless.

**Dead-letter topic.** Broken messages are not dropped and do not crash the processor.
They go to `hazards.dead_letter` with a reason so they can be investigated.

**Internal vs. external addresses in Docker.** Inside Docker, services reach each other
by service name (`redpanda:9092`, `postgres:5432`). Scripts on your Mac use
`localhost:19092` and `localhost:5433`.

## Phase 3: Weather alerts

**Event identity vs. message identity.** An NWS update is a new message with a new id.
Our "event" is the whole chain of messages about one hazard, so we follow each message's
`references` back to the event it belongs to and remember the mapping in a lineage table.

**Choosing a partition key for ordering.** Kafka only orders messages inside one
partition. Keying alerts by their own id would scatter an alert and its update across
partitions, so the update could be processed first. Keying by the VTEC event code keeps
the chain together and in order.

**Lookup cache.** Most alerts only name zones. Fetching a zone's shape on every alert
would hammer the NWS API, so each zone is fetched once and its center is stored in Postgres.

**Dependency injection (simple version).** The weather normalizer needs two database
lookups, but it receives them as plain function arguments. In production we pass real
database functions; in tests we pass tiny fakes. The normalizer stays easy to test.

**Retry vs. dead-letter.** A broken record goes to the dead-letter topic. A temporary
outage (NWS unreachable) is different: we stop without committing the offset so the
same message is retried later, instead of throwing good data away.

## Phase 4: Wildfires

**Natural keys.** When a source gives no id, build one from the fields that together make
a record unique (satellite + time + exact position). The same record then always gets the
same id, and the warehouse dedups it like any other source.

**Overlapping windows.** The poller asks for 2 days of data every 5 minutes. Most of each
download was already seen; that overlap is what makes late-arriving satellite passes safe,
and dedup makes it cheap.

**Polling interval matched to the source.** Satellites pass a few times a day, so polling
every minute would waste requests against our 5,000-per-10-minutes limit.

**Secrets in logs.** The FIRMS key is part of the URL, and error messages include URLs, so
the poller replaces the key with *** before printing anything.

**Configuration over code.** The satellite is a setting (`FIRMS_SOURCE`), because satellite
feeds go down and get retired; switching should not need a code change.

## Phase 5: Regions and rolling windows

**Point-in-polygon.** A state is a polygon; tagging an event means asking which polygon
contains its point. **A spatial index** (an R-tree) first narrows 56 states down to the one
or two whose bounding box contains the point, so each lookup is fast.

**Enrichment.** Adding information the source did not send (here, the region) as the event
passes through the processor, before it is stored.

**Backfill.** Events stored before a new field existed are updated once, at startup, so old
and new data look the same. It only touches rows where the field is still empty, so it is
safe to rerun.

**Event time vs. processing time.** Windows count by when an event happened, not when it
reached us. Otherwise a fire seen at 2 PM but delivered at 5 PM would be counted in the
wrong hour.

**Lateness tolerance and watermarks.** Streaming engines keep window counts in memory and
must eventually close a window; events arriving after that "watermark" are dropped. We
recompute windows from Postgres on every query, so a late event is counted correctly
whenever it arrives. Our effective tolerance is the largest window (24 hours), which covers
FIRMS delivery delays (about 3 hours) and USGS revisions (up to about a day). The cost of
this choice is recomputing on every read, which is trivial at a few thousand events a day;
at millions per day we would switch to incremental counts (for example Spark or Flink).

**View vs. snapshot table.** A view is always current but has no memory. The snapshot table
remembers what the counts were each minute, which is what a "trend over time" chart needs.

## Phase 6: Data quality

**Data contract.** A written-down promise about what every record looks like: which fields
exist, their types, and their allowed values. Code downstream (the map, the cluster
detector) can then trust the data instead of re-checking it everywhere.

**pandera.** A library for declaring those rules on pandas tables. Each rule is a `Check`
with its own error message. We validate one event at a time as a one-row table.

**Lazy validation.** Normally validation stops at the first broken rule. Lazy validation
runs every rule and collects all failures, so the dead-letter reason says everything that
is wrong at once ("latitude must be between -90 and 90; severity must be between 1 and 5").

**Skipped vs. dead-lettered.** Skipped messages are valid but not something we track
(quarry blasts, test alerts, low-confidence fire pixels). Dead-lettered messages are broken
or break the contract. Only dead letters count against the pass rate.

**Exactly-once counting.** The processor may read a message twice after a crash. Each
quality_log row is keyed by the message's Kafka position (topic, partition, offset) and
written in the same transaction as the event, so a re-read adds nothing and every message
is counted exactly once.

**Freshness.** A pipeline can be "green" while a source has silently stopped sending. The
report shows when each feed last delivered and flags one that has been quiet too long.

## Phase 7: Cluster alerts

**Fan-out (many consumers, one topic).** The processor writes `hazards.normalized` once;
the cluster detector reads it with its own consumer group and its own bookmark. More
consumers (the dashboard, a notifier) could read the same topic without changing anything.

**Haversine distance.** The distance between two latitude/longitude points along the curve
of the Earth. Plain subtraction of degrees is wrong because a degree of longitude shrinks
toward the poles.

**Bounding box, then exact check.** Postgres first finds events inside a rough box around
the point (fast, uses an index); Python then measures the true distance only for those.

**Event-time windows.** "Within 6 hours" compares when events happened, not when they
arrived, so a fire detection delivered 3 hours late still joins the right cluster.

**Merging instead of spamming.** A busy area would raise an alert per event. Instead, a new
event near an existing cluster joins it, and one cluster grows.

**Order independence.** After a cluster starts or grows, every event near its center is
swept in, so the same events produce the same cluster whatever order they arrive in.

**Read-your-writes race.** The processor sends to Kafka just before committing to Postgres,
so the detector can see a message before its row is visible. It waits briefly (up to 5
seconds) for the row to appear.

**Tuning on real data.** The first version followed the rule exactly and produced 56
clusters in minutes, most made of quakes too small to feel. A rule that is correct on test
data can still be noisy on real data; a minimum severity fixed it. Settings live in `.env`,
and `scripts/rebuild_clusters.sh` re-runs detection from the start of the topic.

## Phase 8: Star schema

**Operational vs. analytical tables.** `hazard_events` is shaped for the pipeline (fast
upserts by id). Analysts want to slice by day, state, and hazard type, so we copy the data
into a shape built for that.

**Fact and dimension tables.** A fact row records something that happened and holds the
numbers (measures) you add up or average. Dimension rows describe the who / what / where /
when you filter and group by. Facts in the middle, dimensions around it: a star.

**Grain.** The exact meaning of one fact row. Ours: one hazard event, latest version.
Mixing grains (some rows per event, some per version) is the classic way to double count.

**Surrogate keys.** Small integer ids made by the warehouse (region_key 5) instead of the
source's text (CA). Joins are faster and the warehouse does not break if a source renames
something. dim_date uses a readable key (20261221) on purpose, a common convention.

**Degenerate dimension.** A describing value kept in the fact table because it would be a
one-column dimension on its own (here, the NWS alert name).

**Slowly changing dimensions.** Type 1 overwrites the old value; Type 2 adds a new row per
version with valid-from / valid-to dates. Our fact rows are Type 1 because the history
table already keeps every version.

**Incremental load and high-water mark.** Remember how far the last load got and copy only
what changed since. The lookback overlap covers rows that were committed a little after
their timestamp; loading them twice is harmless because every write is an upsert.

## Phase 9: Dashboard

**Streamlit.** A Python library that turns a script into a web page: `st.metric`,
`st.dataframe`, and `st.pydeck_chart` each draw one piece of the page.

**The rerun model.** Every click reruns the whole script from the top. That is why data
loading is wrapped in `st.cache_data(ttl=60)`: the second run within a minute reuses the
result instead of querying Postgres again.

**Fragments.** `st.fragment(run_every=60)` reruns just one part of the page on a timer.
That is how each tab refreshes itself without reloading the browser.

**Serving layer.** The part of a data platform that answers reads. Keeping it separate
(read-only, no Kafka) means a dashboard bug can never damage the data.

**Map layers (pydeck / deck.gl).** Data is drawn as layers on a base map. Dot radius is in
meters, clamped to a pixel range so dots stay visible when zoomed out and do not swallow a
city when zoomed in.

## Phase 10: Reliability

**Chaos testing (fault injection).** Breaking parts of a system on purpose, in a controlled
way, to see what really happens instead of what we hope happens.

**Delivery guarantees.** At-most-once can lose messages. At-least-once can deliver some
twice. Exactly-once means each message has its effect once. We get "effectively once" by
combining at-least-once delivery with idempotent writes (a repeat changes nothing).

**kill -9 (SIGKILL).** The harshest crash: the program gets no chance to clean up, commit,
or say goodbye. It is what a power cut looks like to the rest of the system.

**Consumer group session timeout.** The broker decides a consumer is dead when its
heartbeats stop for `session.timeout.ms`. Until then its partitions are not reassigned.
Too long means slow recovery after a crash; too short means a briefly slow consumer gets
kicked out by mistake. We use 10 seconds with a heartbeat every 3.

**Recovery time vs. catch-up time.** "Back to work" measures how fast the system notices
and restarts; "backlog cleared" also includes how fast it processes what piled up.


## Phase 12: The API

**REST API.** A web service where each URL names some data (`/events`, `/clusters/active`)
and a GET request returns it as JSON. The dashboard is for people; the API is for programs.

**FastAPI and uvicorn.** FastAPI turns a Python function into an endpoint: the function's
parameters become the URL's filters, and their types are checked for us. uvicorn is the web
server that listens for requests and calls those functions.

**Status codes.** 200 means OK, 404 means we do not have that event, 422 means the request
itself is wrong (for example severity 9), and 503 means our database is down, so try later.
Good codes let a program react correctly without reading the message.

**Response model.** A class that lists exactly which fields an answer has. FastAPI checks
every answer against it and builds the `/docs` page from it, so the docs cannot go stale.

**Connection pool.** Logging in to Postgres takes time, so the API keeps a few connections
open and lends one to each request. `check` tests a connection before lending it, which is
how the API recovers by itself after a Postgres restart.

**Dependency injection.** An endpoint says what it needs (`connection: Connection`) and
FastAPI provides it. The tests use this to swap in a connection whose changes are undone.

**Cursor pagination.** Each page ends with a bookmark to its last event, and the next page is
"everything older than the bookmark". Page numbers would repeat events, because new ones keep
arriving at the top.

**SQL injection.** An attack that hides SQL inside an input. We always pass values as
parameters, separately from the SQL text, so an input can never become a command.

## Phase 13: Metrics

**Observability.** Being able to tell what a running system is doing from the outside. The
quality report says whether the DATA is good; metrics say whether the SYSTEM is healthy.

**Prometheus and the pull model.** Each service shows its numbers on a small `/metrics`
page. Prometheus visits (scrapes) every page every 15 seconds and stores the numbers with
the time. Because Prometheus does the asking, a dead service is noticed: it does not answer,
and `up` becomes 0.

**Counter, gauge, histogram.** A counter only goes up (messages processed). A gauge goes up
and down (time of the last success, lag). A histogram counts how many measurements were
under each limit, so we can ask "how fast were 95% of messages?"

**rate().** Turns a counter into "per second". It also handles restarts: a counter that drops
to 0 is understood as a restart, not as negative work.

**p95 (95th percentile).** 95% of messages were at least this fast. An average can look
fine while some messages are very slow; the p95 shows them.

**Labels and cardinality.** A label splits a metric, for example by source. Every different
value is stored as its own series, so labels need few possible values. That is why the API
records `/events/{event_id}` and never the actual id.

**Consumer lag.** The newest message's position minus the consumer's bookmark: how many
messages are waiting. Steady or falling is fine. Growing without stopping means the consumer
is too slow or dead.

**Running is not the same as working.** A poller can be up while every download fails. So
each repeating task also records when it last succeeded.

## Phase 14: Charts and alerts

**Grafana.** Draws charts from data stored somewhere else, here Prometheus. It keeps no
measurements of its own.

**Dashboards as code (provisioning).** Grafana reads its data source and its page from files
in the repo when it starts, instead of someone clicking them together. Changes are reviewed
in git, and a lost container loses nothing.

**Alert states.** Inactive: all is well. Pending: the problem exists, but has not lasted long
enough. Firing: it has, so act.

**Alert fatigue.** If alerts fire for things nobody needs to fix, people stop reading them.
Every alert should mean "someone should do something now", so each of ours names a next step.

**Symptoms and causes.** Lag is a symptom: data is late, whatever the reason. A service being
down is one possible cause. Watching both tells you that something is wrong and where to look.

**Missing data.** A rule about a number that does not exist never fires. That is why
FeedNeverAnswered exists: a poller that never worked has no "last success" to be too old.

## Phase 15: Alert drill

**Drill (game day).** Breaking something on purpose while everyone is ready, to check that the
alarms work. An alarm that has never been tested is only a hope.

**Time to detect and time to recover.** How long until a failure is noticed, and how long
until everything is normal again. Teams track both, often as MTTD and MTTR (the M is "mean",
the average over many incidents).

**Testing at two levels.** `monitoring/alerts_test.yml` checks the rules with invented
numbers: fast, exact, and run on every push. The drill checks the whole chain for real, from
the broker to Prometheus: slow, but it would catch a wrong address or a missing metric.

**Silence is not proof of health.** "No alerts" can mean that all is well, or that the alarm
is not plugged in. Our first real drill found exactly that: see [alert_drill.md](alert_drill.md).

**Cleaning up after yourself.** The drill restarts the processor and deletes its test events
even if it fails or someone presses Ctrl + C. A test must not leave a mess in live data.
