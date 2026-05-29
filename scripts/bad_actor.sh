#!/usr/bin/env bash
# Runs the bad_actor.sql query in a tight loop against the running PostgreSQL container.
# Each iteration fires an unindexed aggregation across the events table.
# Run this while consumer.py is inserting events for maximum DBM impact.
# Datadog DBM will surface the query by latency and show the table scan in the explain plan.
# Press Ctrl+C to stop.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SQL_FILE="$SCRIPT_DIR/../sql/bad_actor.sql"

echo "Bad Actor starting -- fires heavy unindexed queries against events table"
echo "Datadog DBM will surface latency and explain plan within 30-60 seconds"
echo "Press Ctrl+C to stop"
echo ""

count=0
while true; do
    count=$((count + 1))
    printf "[%d] Running bad actor query... " "$count"
    docker exec -i dsm-demo-postgres psql -U postgres dsm_demo -q < "$SQL_FILE" 2>&1 | tail -1
    sleep 0.5
done
