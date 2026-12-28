#!/usr/bin/env bash
# Creates every Kafka topic the project uses.
# It checks first, so running it again does nothing harmful ("idempotent").

BROKERS="redpanda:9092"
ADMIN_API="redpanda:9644"

# Turn off automatic topic creation: a typo in a topic name should fail loudly,
# not silently create a new empty topic. We create every topic on purpose below.
rpk cluster config set auto_create_topics_enabled false -X admin.hosts="$ADMIN_API"

# Report how many messages each consumer group is behind ("lag") on the broker's
# metrics page, refreshed every 15 seconds (as often as Prometheus reads it).
# The broker measures this itself, so lag is visible even when the consumer is dead.
rpk cluster config set enable_consumer_group_metrics '["group","partition","consumer_lag"]' -X admin.hosts="$ADMIN_API"
rpk cluster config set consumer_group_lag_collection_interval_sec 15 -X admin.hosts="$ADMIN_API"

# 3 partitions per topic: enough to show how Kafka splits a topic into parallel
# pieces, small enough to read easily in the console.
PARTITIONS=3

TOPICS="hello.world raw.earthquakes raw.weather_alerts raw.wildfires hazards.normalized hazards.dead_letter"

for topic in $TOPICS; do
  if rpk topic describe "$topic" -X brokers="$BROKERS" > /dev/null 2>&1; then
    echo "Topic $topic already exists, skipping"
  else
    # Replication factor 1 because we only run one broker on a laptop.
    # In production you would use 3 so a broker can die without losing data.
    rpk topic create "$topic" --partitions "$PARTITIONS" --replicas 1 -X brokers="$BROKERS"
  fi
done

echo "Topics now in the cluster:"
rpk topic list -X brokers="$BROKERS"
