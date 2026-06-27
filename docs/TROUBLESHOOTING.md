# Troubleshooting Guide

Common issues and their solutions when running the Twitter Sentiment Analysis Pipeline.

## Table of Contents

- [Startup Issues](#startup-issues)
- [Kafka Issues](#kafka-issues)
- [Producer Issues](#producer-issues)
- [Consumer Issues](#consumer-issues)
- [Dashboard Issues](#dashboard-issues)
- [Database Issues](#database-issues)
- [Docker Issues](#docker-issues)
- [Performance Issues](#performance-issues)

---

## Startup Issues

### Services fail to start with dependency errors

**Symptom:**
```
dependency failed to start: container kafka is unhealthy
```

**Cause:** Kafka takes 15-30 seconds to fully initialize. If health check times out, dependent services fail.

**Fix:**
```bash
# Stop everything and try again
make down
make up

# If persistent, increase health check retries in docker-compose.yml
# or wait and check manually:
docker compose up -d zookeeper
sleep 10
docker compose up -d kafka
sleep 20
docker compose up -d kafka-init producer consumer dashboard
```

### Port already in use

**Symptom:**
```
Error: bind: address already in use (port 9092/8501/2181)
```

**Fix:**
```bash
# Find what's using the port
lsof -i :9092
lsof -i :8501

# Kill the process or use different ports in docker-compose.yml
# Or stop the conflicting service
docker compose down
```

### Out of memory during startup

**Symptom:** Containers get OOM-killed, especially Kafka.

**Fix:**
- Ensure at least 4GB RAM available for Docker
- On Docker Desktop: Settings → Resources → increase memory to 4-6GB
- Close other memory-intensive applications

---

## Kafka Issues

### NoBrokersAvailable

**Symptom:**
```
kafka.errors.NoBrokersAvailable: NoBrokersAvailable
```

**Causes and fixes:**

1. **Kafka not running:**
   ```bash
   docker compose ps kafka
   # If not running, start it:
   docker compose up -d kafka
   ```

2. **Wrong bootstrap server:**
   - Inside Docker: use `kafka:29092`
   - Outside Docker (local dev): use `localhost:9092`
   - Check `KAFKA_BOOTSTRAP_SERVERS` env var

3. **Kafka still initializing:**
   ```bash
   # Wait for health check to pass
   docker compose logs kafka | tail -20
   # Look for: "started (kafka.server.KafkaServer)"
   ```

### Topics not created

**Symptom:** Producer/consumer starts but no messages flow.

**Fix:**
```bash
# Check if topics exist
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# If empty, run topic creation manually
docker exec kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic raw-tweets --partitions 3 --replication-factor 1

docker exec kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic analyzed-tweets --partitions 3 --replication-factor 1
```

### Kafka log segment errors

**Symptom:**
```
ERROR: CorruptRecordException or LogSegmentOffsetOverflowException
```

**Fix:**
```bash
# Nuclear option: delete all Kafka data and restart
make down   # This removes volumes
make up     # Fresh start
```

---

## Producer Issues

### Producer sending but no messages in topic

**Check:**
```bash
# Verify messages are actually in the topic
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic raw-tweets \
  --from-beginning \
  --max-messages 3

# Check producer logs for errors
make logs-producer
```

**Common causes:**
- Topic doesn't exist (auto-create is disabled)
- Wrong topic name in config
- Serialization error (check JSON encoding)

### Producer rate is lower than configured

**Cause:** System sleep timer granularity or Kafka backpressure.

**Fix:**
- Check CPU usage of producer container
- Reduce `linger_ms` for lower latency
- Increase `batch_size` for higher throughput
- Monitor `_on_send_error` callbacks in logs

---

## Consumer Issues

### Consumer not receiving messages

**Diagnosis:**
```bash
# 1. Check consumer group membership
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group sentiment-analyzers --describe

# 2. Check if consumer is connected
make logs-consumer

# 3. Verify topic has messages
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic raw-tweets
```

**Common causes:**
- Consumer started before producer; offset set to "latest" means it won't see old messages
- Consumer group rebalancing (check for rebalance logs)
- Wrong topic name

**Fix for missing historical messages:**
```bash
# Reset offsets to beginning (stop consumer first)
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group sentiment-analyzers \
  --topic raw-tweets \
  --reset-offsets --to-earliest --execute
```

### Consumer processing is slow

**Symptoms:** High consumer lag, batches taking long to flush.

**Diagnosis:**
```bash
# Check consumer lag
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group sentiment-analyzers --describe
```

**Fixes:**
1. Scale consumers: `make scale N=3`
2. Increase batch size in consumer code
3. Check SQLite write performance (WAL checkpoint)
4. Check CPU/memory of consumer container

### VADER/TextBlob import errors

**Symptom:**
```
ModuleNotFoundError: No module named 'vaderSentiment'
```

**Fix:**
```bash
# If running locally
pip install vaderSentiment textblob
python -m textblob.download_corpora

# If in Docker, rebuild the image
make build
```

---

## Dashboard Issues

### Dashboard shows "Waiting for data..."

**Diagnosis:**
1. Is the database file present?
   ```bash
   docker exec sentiment-dashboard ls -la /app/data/tweets.db
   ```

2. Does the database have data?
   ```bash
   docker exec sentiment-dashboard python -c "
   import sqlite3
   conn = sqlite3.connect('/app/data/tweets.db')
   print(conn.execute('SELECT COUNT(*) FROM tweets').fetchone())
   "
   ```

3. Is the consumer writing?
   ```bash
   make logs-consumer
   ```

**Common causes:**
- Shared volume not mounted correctly
- Consumer hasn't processed any messages yet (wait 10-15 seconds)
- Database path mismatch between consumer and dashboard

### Dashboard crashes with StreamlitAPIException

**Symptom:** Dashboard container restarts repeatedly.

**Fix:**
```bash
# Check dashboard logs for the specific error
make logs-dashboard

# Common fix: clear Streamlit cache
docker exec sentiment-dashboard rm -rf /root/.streamlit/cache
docker compose restart dashboard
```

### Dashboard is slow/unresponsive

**Causes:**
- Large database (>100k rows) with unoptimized queries
- Low `DASHBOARD_REFRESH_INTERVAL` (too frequent refreshes)
- Insufficient container memory

**Fixes:**
- Increase refresh interval: `DASHBOARD_REFRESH_INTERVAL=5`
- Reduce default time window: `DASHBOARD_DEFAULT_WINDOW=15`
- Add LIMIT to large queries
- Increase container memory limit

---

## Database Issues

### SQLite "database is locked"

**Symptom:**
```
sqlite3.OperationalError: database is locked
```

**Cause:** Multiple writers contending, or WAL checkpoint blocking.

**Fixes:**
- Verify only one consumer writes to the DB (or use batch inserts)
- Check WAL file size: large WAL = checkpoint needed
  ```bash
  docker exec sentiment-dashboard ls -la /app/data/tweets.db*
  ```
- Force checkpoint:
  ```bash
  docker exec sentiment-dashboard python -c "
  import sqlite3
  conn = sqlite3.connect('/app/data/tweets.db')
  conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
  "
  ```

### Database file is very large

**Cause:** No data retention policy; tweets accumulate indefinitely.

**Fix:** Add periodic cleanup:
```sql
-- Delete tweets older than 7 days
DELETE FROM tweets WHERE created_at < datetime('now', '-7 days');
VACUUM;
```

### Database corruption

**Symptom:** Queries return errors, data inconsistencies.

**Fix:**
```bash
# Check integrity
sqlite3 data/tweets.db "PRAGMA integrity_check;"

# If corrupted, recover what's possible
sqlite3 data/tweets.db ".dump" | sqlite3 data/tweets_recovered.db

# Or start fresh (data loss)
rm data/tweets.db
# Consumer will recreate the table on next start
```

---

## Docker Issues

### Images won't build

**Symptom:** `pip install` fails during Docker build.

**Fixes:**
```bash
# Clear Docker build cache
docker builder prune

# Rebuild without cache
docker compose build --no-cache

# Check network (pip needs internet access)
docker run --rm python:3.11-slim pip install requests
```

### Containers keep restarting

**Diagnosis:**
```bash
# Check exit codes
docker compose ps -a

# Check logs for the crashing service
docker compose logs --tail=50 consumer

# Common exit codes:
# 137 = OOM killed (increase memory)
# 1 = Application error (check logs)
# 143 = SIGTERM (normal shutdown)
```

### Volume permission issues

**Symptom:** Permission denied writing to `/app/data/`.

**Fix:**
```bash
# Check volume ownership
docker exec sentiment-dashboard ls -la /app/data/

# Fix permissions in Dockerfile:
# RUN chown -R 1000:1000 /app/data
```

### Disk space exhaustion

```bash
# Check Docker disk usage
docker system df

# Clean up unused resources
docker system prune -f

# Remove unused volumes
docker volume prune -f
```

---

## Performance Issues

### High CPU usage

| Service | Expected CPU | Investigation |
|---------|-------------|---------------|
| Kafka | 5-20% | Check I/O wait, message throughput |
| Producer | 1-5% | Check configured rate |
| Consumer | 5-15% | VADER/TextBlob analysis per message |
| Dashboard | 2-10% | Streamlit re-rendering, query execution |

**Mitigation:**
- Reduce `PRODUCER_RATE` if testing
- Increase consumer batch size to reduce per-message overhead
- Increase `DASHBOARD_REFRESH_INTERVAL` to reduce query frequency

### High memory usage

| Service | Expected Memory | Max Recommended |
|---------|----------------|-----------------|
| Kafka | 1-2GB | Set `KAFKA_HEAP_OPTS=-Xmx1G` |
| Zookeeper | 256-512MB | Set `ZOOKEEPER_HEAP_OPTS=-Xmx256M` |
| Producer | 100-200MB | Normal for Python + Kafka client |
| Consumer | 200-400MB | VADER model loaded in memory |
| Dashboard | 200-500MB | Streamlit + Pandas DataFrames |

### Network latency between services

All services share a Docker bridge network. If you see connection timeouts:

```bash
# Test connectivity between containers
docker exec tweet-producer python -c "
import socket
s = socket.socket()
s.settimeout(5)
s.connect(('kafka', 29092))
print('Connected!')
s.close()
"
```

---

## Getting Help

If none of these solutions resolve your issue:

1. **Collect diagnostic information:**
   ```bash
   make ps > diagnostics.txt
   docker compose logs --tail=100 >> diagnostics.txt
   docker system df >> diagnostics.txt
   ```

2. **Search existing issues** on the repository

3. **Open a new issue** with:
   - Steps to reproduce
   - Expected vs actual behavior
   - Docker/OS versions (`docker --version`, `uname -a`)
   - Relevant log output
   - Contents of `diagnostics.txt`
