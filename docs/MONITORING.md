# Monitoring and Observability

This guide covers monitoring the pipeline in production, setting up alerts, and understanding system health.

## Table of Contents

- [Structured Logging](#structured-logging)
- [Key Metrics](#key-metrics)
- [Health Checks](#health-checks)
- [Kafka Monitoring](#kafka-monitoring)
- [Application Monitoring](#application-monitoring)
- [Alerting Rules](#alerting-rules)
- [Prometheus + Grafana Setup](#prometheus--grafana-setup)
- [Log Aggregation](#log-aggregation)

---

## Structured Logging

All services emit JSON-structured logs to stdout:

```json
{
  "timestamp": "2026-06-21T10:30:00.123456+00:00",
  "level": "INFO",
  "logger": "tweet-producer",
  "message": "Tweets produced: 500"
}
```

### Log Levels

| Level | Usage |
|-------|-------|
| DEBUG | Per-message delivery confirmations, detailed processing steps |
| INFO | Periodic batch counts, lifecycle events (start/stop) |
| WARNING | Recoverable issues (reconnection attempts) |
| ERROR | Failed operations (Kafka errors, DB write failures) |

### Viewing Logs

```bash
# All services
make logs

# Specific service
make logs-producer
make logs-consumer
make logs-dashboard

# Filter by level (using jq)
docker compose logs consumer | jq 'select(.level == "ERROR")'

# Follow with timestamp
docker compose logs -f --timestamps consumer
```

---

## Key Metrics

### Pipeline Health Metrics

| Metric | Source | Healthy Range | Alert Threshold |
|--------|--------|---------------|-----------------|
| Producer throughput | Producer logs | ~PRODUCER_RATE/sec | < 50% of configured rate |
| Consumer lag | Kafka consumer groups | < 100 messages | > 1000 messages |
| Consumer processing rate | Consumer logs | ~PRODUCER_RATE/sec | < 50% of producer rate |
| DB write latency | Consumer batch logs | < 100ms per batch | > 500ms |
| Dashboard query latency | Dashboard response time | < 500ms | > 2000ms |
| SQLite DB size | File system | Growing steadily | > 80% of disk |

### Business Metrics

| Metric | Source | Description |
|--------|--------|-------------|
| Sentiment distribution | Dashboard/DB | % positive/negative/neutral |
| Tweets per minute | Throughput chart | Processing volume |
| Top trending hashtags | Dashboard | Popular topics |
| Avg sentiment by topic | DB query | Topic-level health |

---

## Health Checks

### Docker Compose Health Checks

Built into `docker-compose.yml`:

```yaml
# Zookeeper
healthcheck:
  test: ["CMD-SHELL", "echo ruok | nc localhost 2181 | grep imok"]
  interval: 10s
  timeout: 5s
  retries: 5

# Kafka
healthcheck:
  test: ["CMD", "kafka-broker-api-versions", "--bootstrap-server", "localhost:9092"]
  interval: 10s
  timeout: 10s
  retries: 10
```

### Manual Health Verification

```bash
# Check all service status
make ps

# Verify Kafka broker is responsive
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

# Verify topics exist
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Check consumer group status
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group sentiment-analyzers \
  --describe

# Verify database is accessible
docker exec sentiment-dashboard python -c "
from storage.db import TweetDatabase
db = TweetDatabase()
print(f'Total tweets: {db.get_total_count()}')
"
```

---

## Kafka Monitoring

### Consumer Lag

Consumer lag is the most critical metric — it indicates whether consumers can keep up with producers.

```bash
# Check consumer lag
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group sentiment-analyzers \
  --describe

# Expected output:
# GROUP             TOPIC        PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
# sentiment-analyzers raw-tweets 0          1500            1502            2
# sentiment-analyzers raw-tweets 1          1498            1500            2
# sentiment-analyzers raw-tweets 2          1501            1501            0
```

**Interpretation:**
- LAG < 10: Healthy, consumer is keeping up
- LAG 10-100: Acceptable, minor processing delay
- LAG 100-1000: Warning, consumer falling behind
- LAG > 1000: Critical, scale consumers or investigate bottleneck

### Topic Statistics

```bash
# Describe topic configuration
docker exec kafka kafka-topics --describe \
  --bootstrap-server localhost:9092 \
  --topic raw-tweets

# Check message count per partition
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic raw-tweets
```

---

## Application Monitoring

### Producer Metrics (from logs)

Key log patterns to monitor:

```
"Tweets produced: {count}"     → Track total output
"Failed to deliver tweet: ..."  → Alert on delivery failures
"Kafka error: ..."              → Alert on connection issues
```

### Consumer Metrics (from logs)

```
"Batch stored: {N} tweets (total: {T})"  → Track processing throughput
"Kafka error: ..."                        → Alert on connection issues
"Consumer stopped"                        → Alert on unexpected shutdown
```

### Database Metrics

```bash
# Database file size
ls -lh data/tweets.db

# Row count and growth rate
sqlite3 data/tweets.db "
SELECT
  COUNT(*) as total_rows,
  MIN(created_at) as oldest,
  MAX(created_at) as newest
FROM tweets;
"

# Check WAL file size (indicates write pressure)
ls -lh data/tweets.db-wal
```

---

## Alerting Rules

### Critical Alerts (Page immediately)

| Condition | Check Command | Action |
|-----------|---------------|--------|
| Kafka broker down | Health check fails | Restart Kafka, check disk space |
| Consumer group has no active members | `kafka-consumer-groups --describe` shows no members | Restart consumer(s) |
| Consumer lag > 5000 | Consumer group lag check | Scale consumers, check processing errors |
| SQLite disk > 90% | `df -h` on data volume | Archive old data, increase disk |

### Warning Alerts (Investigate within 1 hour)

| Condition | Check | Action |
|-----------|-------|--------|
| Consumer lag > 500 | Consumer group lag | Monitor trend, consider scaling |
| Producer error rate > 1% | Producer error logs | Check Kafka health, network |
| DB write latency > 200ms | Consumer batch timing | Check disk I/O, consider optimization |
| Dashboard response > 3s | Dashboard load time | Optimize queries, check DB size |

### Informational (Review daily)

| Condition | Description |
|-----------|-------------|
| DB size growth rate | Track for capacity planning |
| Sentiment distribution shift | Significant change in pos/neg ratio |
| Topic volume imbalance | One topic dominating others |

---

## Prometheus + Grafana Setup

### Adding Prometheus Metrics

To add Prometheus metrics to the pipeline, install `prometheus-client`:

```bash
pip install prometheus-client
```

Add to the consumer:

```python
from prometheus_client import Counter, Histogram, Gauge, start_http_server

# Metrics
tweets_processed = Counter('tweets_processed_total', 'Total tweets processed', ['topic', 'sentiment'])
processing_time = Histogram('tweet_processing_seconds', 'Time to process a tweet')
consumer_lag = Gauge('consumer_lag', 'Current consumer lag', ['partition'])

# Start metrics server
start_http_server(8000)
```

### Grafana Dashboard (JSON Model)

Import this dashboard configuration into Grafana:

```json
{
  "title": "Twitter Sentiment Pipeline",
  "panels": [
    {
      "title": "Tweets Processed/sec",
      "type": "graph",
      "targets": [{"expr": "rate(tweets_processed_total[1m])"}]
    },
    {
      "title": "Consumer Lag",
      "type": "graph",
      "targets": [{"expr": "consumer_lag"}]
    },
    {
      "title": "Processing Latency (p95)",
      "type": "stat",
      "targets": [{"expr": "histogram_quantile(0.95, tweet_processing_seconds_bucket)"}]
    },
    {
      "title": "Sentiment Distribution",
      "type": "piechart",
      "targets": [{"expr": "sum by (sentiment)(tweets_processed_total)"}]
    }
  ]
}
```

---

## Log Aggregation

### ELK Stack (Elasticsearch + Logstash + Kibana)

Since all services output JSON logs, they integrate directly with ELK:

```yaml
# docker-compose.monitoring.yml (add to your stack)
services:
  elasticsearch:
    image: elasticsearch:8.11.0
    environment:
      - discovery.type=single-node
    ports:
      - "9200:9200"

  logstash:
    image: logstash:8.11.0
    volumes:
      - ./logstash.conf:/usr/share/logstash/pipeline/logstash.conf

  kibana:
    image: kibana:8.11.0
    ports:
      - "5601:5601"
```

### Loki + Grafana (Lightweight Alternative)

```yaml
services:
  loki:
    image: grafana/loki:2.9.0
    ports:
      - "3100:3100"

  promtail:
    image: grafana/promtail:2.9.0
    volumes:
      - /var/log:/var/log
      - ./promtail-config.yml:/etc/promtail/config.yml
```

### Useful Log Queries

```
# Find all errors in the last hour
{service="consumer"} |= "ERROR" | json

# Track batch sizes
{service="consumer"} |= "Batch stored" | json | line_format "{{.count}}"

# Find slow batches
{service="consumer"} | json | processing_time > 100ms
```

---

## Runbook: Common Issues

### Consumer lag increasing steadily

1. Check consumer count: `make ps` — are all consumers running?
2. Check for errors: `make logs-consumer | grep ERROR`
3. Check DB write speed: look for slow batch messages
4. Scale consumers: `make scale N=3`
5. If lag persists, check Kafka disk I/O and consumer CPU

### Dashboard not updating

1. Check dashboard is running: `make ps`
2. Check DB has recent data: `sqlite3 data/tweets.db "SELECT MAX(created_at) FROM tweets;"`
3. Check consumer is writing: `make logs-consumer`
4. Restart dashboard: `docker compose restart dashboard`

### Kafka disk filling up

1. Check retention: default is 7 days or 1GB per partition
2. Reduce retention: set `KAFKA_LOG_RETENTION_HOURS=24` 
3. Delete old segments: `kafka-delete-records` (careful!)
4. Increase disk or add brokers for horizontal scaling
