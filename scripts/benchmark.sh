#!/bin/bash
set -e

DURATION=${1:-30}
DB_CONTAINER="$(docker compose ps -q consumer | head -1)"
DB_PATH="/app/data/tweets.db"

echo "=== Pipeline Benchmark ==="
echo "Duration: ${DURATION}s"
echo ""

if [ -z "$DB_CONTAINER" ]; then
    echo "Error: Consumer container not running."
    exit 1
fi

# Get starting count
START_COUNT=$(docker exec "$DB_CONTAINER" sqlite3 "$DB_PATH" "SELECT COUNT(*) FROM tweets;")
echo "Starting tweet count: $START_COUNT"
echo "Measuring throughput over ${DURATION}s..."

sleep "$DURATION"

# Get ending count
END_COUNT=$(docker exec "$DB_CONTAINER" sqlite3 "$DB_PATH" "SELECT COUNT(*) FROM tweets;")
PROCESSED=$((END_COUNT - START_COUNT))
RATE=$(echo "scale=2; $PROCESSED / $DURATION" | bc)

echo ""
echo "=== Results ==="
echo "Tweets processed: $PROCESSED"
echo "Duration: ${DURATION}s"
echo "Throughput: ${RATE} tweets/sec"
echo ""

# Sentiment breakdown for the window
echo "Sentiment breakdown (last ${DURATION}s):"
docker exec "$DB_CONTAINER" sqlite3 "$DB_PATH" \
    "SELECT sentiment_label, COUNT(*) as count, ROUND(AVG(combined_score), 4) as avg_score FROM tweets ORDER BY count DESC;" \
    | while IFS='|' read -r label count avg; do
        printf "  %-10s %5s tweets (avg score: %s)\n" "$label" "$count" "$avg"
    done

echo ""
echo "Consumer lag (approximate):"
docker compose logs --tail=5 consumer 2>&1 | grep "Batch stored" | tail -1
