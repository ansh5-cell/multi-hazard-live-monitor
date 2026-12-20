#!/usr/bin/env bash
# Creates every Kafka topic the project uses.
# It checks first, so running it again does nothing harmful ("idempotent").

BROKERS="redpanda:9092"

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
