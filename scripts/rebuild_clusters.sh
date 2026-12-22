#!/bin/sh
# Throws away all cluster alerts and rebuilds them from the start of the
# hazards.normalized topic. Use it after changing the CLUSTER_* settings in .env.
# Run from the project root:  sh scripts/rebuild_clusters.sh
set -e

echo "1/4 Stopping the cluster detector..."
docker compose stop cluster-detector

echo "2/4 Deleting the old clusters..."
docker exec postgres psql -U hazards -d hazards -c "TRUNCATE cluster_members, cluster_alerts"

echo "3/4 Moving the detector's bookmark back to the oldest message..."
docker exec redpanda rpk group seek cluster-detector --to start

echo "4/4 Starting the detector again (it re-reads everything with the new settings)..."
docker compose up -d --build cluster-detector

echo "Done. Watch it with: docker compose logs -f cluster-detector"
