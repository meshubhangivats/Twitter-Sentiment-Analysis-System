#!/bin/bash
set -e

BACKUP_DIR="${BACKUP_DIR:-backups}"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
DB_CONTAINER="$(docker compose ps -q consumer | head -1)"
DB_PATH="/app/data/tweets.db"
BACKUP_FILE="${BACKUP_DIR}/tweets_${TIMESTAMP}.db"

mkdir -p "$BACKUP_DIR"

echo "=== SQLite Backup ==="
echo "Timestamp: $TIMESTAMP"
echo ""

if [ -z "$DB_CONTAINER" ]; then
    echo "Error: Consumer container not running. Cannot access database."
    exit 1
fi

# Use SQLite backup command (safe for WAL mode)
echo "Running backup from container..."
docker exec "$DB_CONTAINER" sqlite3 "$DB_PATH" ".backup /tmp/backup.db"
docker cp "$DB_CONTAINER:/tmp/backup.db" "$BACKUP_FILE"
docker exec "$DB_CONTAINER" rm -f /tmp/backup.db

SIZE=$(du -h "$BACKUP_FILE" | cut -f1)
echo "Backup saved: $BACKUP_FILE ($SIZE)"

# Keep only last 10 backups
BACKUP_COUNT=$(ls -1 "$BACKUP_DIR"/tweets_*.db 2>/dev/null | wc -l)
if [ "$BACKUP_COUNT" -gt 10 ]; then
    echo "Pruning old backups (keeping last 10)..."
    ls -1t "$BACKUP_DIR"/tweets_*.db | tail -n +11 | xargs rm -f
fi

echo "Done."
