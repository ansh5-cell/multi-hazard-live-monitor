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
