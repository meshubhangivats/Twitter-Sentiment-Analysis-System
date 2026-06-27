# Performance Tuning Guide

This guide covers performance optimization strategies for the Twitter Sentiment Analysis Pipeline at various scales.

## Table of Contents

- [Baseline Performance](#baseline-performance)
- [Producer Tuning](#producer-tuning)
- [Consumer Tuning](#consumer-tuning)
- [Kafka Tuning](#kafka-tuning)
- [Database Tuning](#database-tuning)
- [Dashboard Tuning](#dashboard-tuning)
- [Scaling Strategies](#scaling-strategies)
- [Benchmarking](#benchmarking)

---

## Baseline Performance

Default configuration performance (single instance of each service):

| Metric | Default Config | Notes |
|--------|---------------|-------|
| Producer throughput | 10 tweets/sec | Configurable via `PRODUCER_RATE` |
| Consumer throughput | ~200 tweets/sec | Bottlenecked by NLP analysis |
| End-to-end latency | 1-3 seconds | From generation to dashboard display |
| DB write throughput | ~500 inserts/sec | Batch mode, WAL enabled |
| Dashboard refresh | 2 seconds | Configurable via `DASHBOARD_REFRESH_INTERVAL` |

---

## Producer Tuning

### Increase Throughput

```bash
# Higher tweet rate
PRODUCER_RATE=100

# Larger Kafka batches (default 16KB)
PRODUCER_BATCH_SIZE=65536

# Higher linger time (accumulate more messages per batch)
# Edit producer code: linger_ms=50 (default: 10)
```

### Producer Configuration Options

| Parameter | Default | Tuned | Effect |
|-----------|---------|-------|--------|
| `PRODUCER_RATE` | 10 | 50-200 | Messages per second |
| `PRODUCER_BATCH_SIZE` | 16384 | 65536 | Bytes per batch |
| `linger_ms` | 10 | 50-100 | Wait time to fill batch |
| `acks` | "all" | "1" | Trade durability for speed |
| `compression_type` | None | "lz4" | Reduce network bandwidth |

### When to Tune

- If Kafka is underutilized (low broker CPU, network)
- If you need higher simulated load for stress testing
- If producer CPU is low and you want more throughput

---

## Consumer Tuning

### NLP Analysis Optimization

The sentiment analysis step is the main bottleneck:

| Operation | Avg Time | Notes |
|-----------|----------|-------|
| VADER analysis | ~0.5ms | Very fast, rule-based |
| TextBlob analysis | ~2ms | Pattern lookup |
| Total per tweet | ~3ms | Limits to ~300 tweets/sec/consumer |

### Consumer Configuration Options

| Parameter | Default | Tuned | Effect |
|-----------|---------|-------|--------|
| `max_poll_records` | 100 | 500 | Messages per poll cycle |
| `auto_commit_interval_ms` | 5000 | 10000 | Less frequent commits |
| Batch size (DB) | 50 | 200 | Larger DB write batches |
| Batch flush interval | 2s | 5s | Less frequent DB flushes |

### Scaling Consumers

```bash
# Scale to match partition count (max useful = partition count)
make scale N=3

# Each consumer gets ~1 partition with 3 partitions total
# Beyond 3, extra consumers sit idle
```

### Pre-computing Analysis

For very high throughput, pre-load the VADER lexicon:

```python
# Already done by default in SentimentAnalyzer.__init__
# VADER loads lexicon once, reuses for all analyses
```

---

## Kafka Tuning

### Topic Configuration

```bash
# Optimal partition count depends on desired parallelism
# Rule of thumb: partitions = max(expected_consumer_count, expected_throughput_MB/s * 3)

# For this pipeline:
# 10 tweets/sec → 3 partitions (default) is sufficient
# 100 tweets/sec → 6 partitions recommended
# 1000 tweets/sec → 12+ partitions recommended
```

### Broker Configuration

| Parameter | Default | Production | Effect |
|-----------|---------|------------|--------|
| `num.network.threads` | 3 | 8 | Network request handling |
| `num.io.threads` | 8 | 16 | I/O operation threads |
| `log.retention.hours` | 168 | 24-72 | Disk usage control |
| `log.segment.bytes` | 1GB | 512MB | Faster cleanup |
| `socket.send.buffer.bytes` | 100KB | 1MB | Network throughput |
| `socket.receive.buffer.bytes` | 100KB | 1MB | Network throughput |

### Message Retention

```bash
# Reduce retention for lower disk usage
# Set per-topic:
kafka-configs --alter \
  --bootstrap-server localhost:9092 \
  --entity-type topics \
  --entity-name raw-tweets \
  --add-config retention.ms=86400000  # 24 hours
```

---

## Database Tuning

### SQLite PRAGMA Optimization

Current settings:
```sql
PRAGMA journal_mode=WAL;      -- Already set
PRAGMA synchronous=NORMAL;    -- Already set
```

Additional PRAGMAs for higher throughput:
```sql
PRAGMA cache_size=-64000;     -- 64MB page cache (default ~2MB)
PRAGMA temp_store=MEMORY;     -- Keep temp tables in RAM
PRAGMA mmap_size=268435456;   -- Memory-map 256MB of DB file
```

### Batch Size Impact

| Batch Size | Write Throughput | Latency to Dashboard |
|------------|-----------------|---------------------|
| 1 (single) | ~100/sec | <1 second |
| 50 (default) | ~500/sec | 1-5 seconds |
| 200 | ~1000/sec | 5-20 seconds |
| 1000 | ~2000/sec | 20-100 seconds |

Choose based on your latency vs throughput requirements.

### Index Maintenance

The three indexes (created_at, sentiment_label, topic) add overhead per insert but speed up dashboard queries. At very high volumes:

```sql
-- Check index overhead
EXPLAIN QUERY PLAN SELECT * FROM tweets WHERE created_at > '...' AND sentiment_label = 'positive';

-- If needed, consider composite index:
CREATE INDEX idx_created_sentiment ON tweets(created_at, sentiment_label);
```

### Data Retention

For long-running deployments, implement cleanup:

```sql
-- Delete old data (run periodically)
DELETE FROM tweets WHERE created_at < datetime('now', '-7 days');

-- Reclaim space
VACUUM;

-- Or use WITHOUT ROWID for slightly better scan performance on UUID PKs
```

---

## Dashboard Tuning

### Reduce Query Load

| Setting | Default | Optimized | Effect |
|---------|---------|-----------|--------|
| `DASHBOARD_REFRESH_INTERVAL` | 2s | 5-10s | Fewer DB queries |
| `DASHBOARD_DEFAULT_WINDOW` | 30min | 15min | Less data scanned per query |
| Recent tweets limit | 20 | 10 | Smaller result sets |

### Streamlit Caching

The dashboard uses `@st.cache_resource` for the DB connection. For expensive queries:

```python
@st.cache_data(ttl=5)  # Cache results for 5 seconds
def get_cached_sentiment_distribution(minutes):
    return db.get_sentiment_distribution(minutes=minutes)
```

### Reduce Chart Rendering Cost

- Limit data points in time-series charts (aggregate to larger buckets at scale)
- Use `st.plotly_chart(fig, use_container_width=True)` (already done)
- Avoid rendering very large DataFrames (limit to 20-50 rows)

---

## Scaling Strategies

### Scaling by Pipeline Stage

| Stage | Scaling Method | Max Scale |
|-------|---------------|-----------|
| Producer | Increase `PRODUCER_RATE` | ~1000/sec (single instance) |
| Kafka | Add partitions + brokers | Effectively unlimited |
| Consumer | Add instances (`make scale N=3`) | Limited by partition count |
| Storage | Replace SQLite with PostgreSQL/TimescaleDB | Effectively unlimited |
| Dashboard | Add caching layer (Redis) | Horizontal behind LB |

### Scaling Decision Tree

```
Is consumer lag growing?
├── Yes → Scale consumers: make scale N=3
│   └── Still growing?
│       ├── Yes → Add partitions (requires topic recreation)
│       └── No → Done
└── No
    Is dashboard slow?
    ├── Yes → Increase refresh interval, reduce time window
    │   └── Still slow?
    │       ├── Yes → Replace SQLite with PostgreSQL
    │       └── No → Done
    └── No → System is healthy
```

### Beyond SQLite (When to Migrate)

Migrate away from SQLite when:
- Write throughput needed > 2000/sec sustained
- Multiple dashboard instances need to read simultaneously from different hosts
- Data volume exceeds 10GB
- You need point-in-time recovery or streaming replication

Recommended alternatives:
1. **PostgreSQL** — General purpose, strong consistency
2. **TimescaleDB** — Time-series optimized (built on PostgreSQL)
3. **ClickHouse** — Analytical queries at massive scale

---

## Benchmarking

### Quick Throughput Test

```bash
# Test producer throughput (no Kafka needed)
python -c "
import time
from producer.tweet_producer import TweetGenerator
gen = TweetGenerator()
start = time.time()
for _ in range(10000):
    gen.generate_tweet()
elapsed = time.time() - start
print(f'Generated 10000 tweets in {elapsed:.2f}s ({10000/elapsed:.0f} tweets/sec)')
"

# Test sentiment analysis throughput
python -c "
import time
from consumer.sentiment_consumer import SentimentAnalyzer
from producer.tweet_producer import TweetGenerator
analyzer = SentimentAnalyzer()
gen = TweetGenerator()
tweets = [gen.generate_tweet() for _ in range(1000)]
start = time.time()
for t in tweets:
    analyzer.analyze(t['text'])
elapsed = time.time() - start
print(f'Analyzed 1000 tweets in {elapsed:.2f}s ({1000/elapsed:.0f} tweets/sec)')
"

# Test database write throughput
python -c "
import time, os, tempfile
from storage.db import TweetDatabase
from producer.tweet_producer import TweetGenerator
from consumer.sentiment_consumer import SentimentAnalyzer

db_path = os.path.join(tempfile.gettempdir(), 'bench.db')
db = TweetDatabase(db_path)
gen = TweetGenerator()
analyzer = SentimentAnalyzer()

tweets = []
for _ in range(1000):
    t = gen.generate_tweet()
    t.update(analyzer.analyze(t['text']))
    t['tweet_timestamp'] = t['timestamp']
    tweets.append(t)

start = time.time()
db.insert_tweets_batch(tweets)
elapsed = time.time() - start
print(f'Inserted 1000 tweets in {elapsed:.3f}s ({1000/elapsed:.0f} inserts/sec)')
os.remove(db_path)
"
```

### End-to-End Latency Test

```bash
# Measure time from production to dashboard visibility
# 1. Note current time
# 2. Send a single tweet with unique text
# 3. Query DB until it appears
# 4. Difference = end-to-end latency

python -c "
import time, json
from kafka import KafkaProducer
from storage.db import TweetDatabase
import config

producer = KafkaProducer(
    bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8'),
)

marker = f'LATENCY_TEST_{int(time.time())}'
tweet = {'id': marker, 'text': marker, 'username': 'test', 'topic': 'tech',
         'hashtags': [], 'timestamp': '', 'retweet_count': 0, 'like_count': 0,
         'followers_count': 0}

start = time.time()
producer.send(config.KAFKA_RAW_TOPIC, key='tech', value=tweet)
producer.flush()

db = TweetDatabase()
while True:
    rows = db.get_recent_tweets(limit=5)
    if any(r['id'] == marker for r in rows):
        latency = time.time() - start
        print(f'End-to-end latency: {latency:.2f}s')
        break
    time.sleep(0.1)
"
```
