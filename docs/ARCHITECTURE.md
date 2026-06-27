# Architecture

This document describes the system architecture, data flow, and design decisions behind the Twitter Sentiment Analysis Pipeline.

## System Overview

The pipeline is a real-time stream processing system that ingests simulated tweets, performs NLP-based sentiment analysis, stores results, and visualizes trends through a live dashboard.

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                              Docker Compose Network                               │
│                                                                                  │
│  ┌────────────┐     ┌───────────────────────────┐     ┌────────────────────┐    │
│  │  Producer   │────▶│         Kafka              │────▶│     Consumer       │    │
│  │ (Simulated │     │                           │     │  (Sentiment NLP)   │    │
│  │   Tweets)  │     │  Topics:                  │     │                    │    │
│  └────────────┘     │   - raw-tweets (3 parts)  │     │  VADER + TextBlob  │    │
│                     │   - analyzed-tweets        │     └─────────┬──────────┘    │
│                     └───────────────────────────┘               │               │
│                                                                  │               │
│  ┌────────────┐                                    ┌────────────▼──────────┐    │
│  │ Zookeeper  │ (Kafka coordination)               │       SQLite          │    │
│  └────────────┘                                    │     (WAL mode)        │    │
│                                                    └────────────┬──────────┘    │
│                                                                  │               │
│                                                    ┌────────────▼──────────┐    │
│                                                    │   Streamlit Dashboard  │    │
│                                                    │   (localhost:8501)     │    │
│                                                    └───────────────────────┘    │
└──────────────────────────────────────────────────────────────────────────────────┘
```

## Components

### 1. Tweet Producer (`producer/tweet_producer.py`)

**Responsibility:** Generate realistic simulated tweets and publish them to Kafka.

- Generates tweets across 5 topic categories: tech, sports, politics, entertainment, weather
- Uses template-based generation with sentiment-aware content (positive/negative/neutral)
- Publishes to the `raw-tweets` Kafka topic with the tweet topic as the message key
- Configurable production rate (default: 10 tweets/second)
- Graceful shutdown on SIGINT/SIGTERM

**Design Decisions:**
- Template-based generation ensures realistic, readable tweets without requiring API keys
- Using topic as the Kafka key ensures all tweets about the same topic land on the same partition, enabling ordered processing per topic
- Weighted sentiment distribution (35% positive, 30% negative, 35% neutral) mimics real-world patterns

### 2. Sentiment Consumer (`consumer/sentiment_consumer.py`)

**Responsibility:** Consume raw tweets, perform sentiment analysis, store results, and republish enriched data.

- Subscribes to `raw-tweets` topic as part of `sentiment-analyzers` consumer group
- Performs dual-model sentiment analysis (VADER + TextBlob)
- Batch-inserts results into SQLite for efficiency
- Republishes enriched tweets to `analyzed-tweets` topic for downstream consumers
- Supports horizontal scaling via Kafka consumer groups

**Design Decisions:**
- Weighted scoring (70% VADER, 30% TextBlob) leverages VADER's social media optimization while adding TextBlob's pattern-based analysis
- Batch processing (50 tweets or 2-second intervals) reduces SQLite write amplification
- Consumer group model enables scaling: Kafka auto-rebalances partitions across instances

### 3. Storage Layer (`storage/db.py`)

**Responsibility:** Persist analyzed tweets and provide query interfaces for the dashboard.

- SQLite with WAL (Write-Ahead Logging) mode for concurrent read/write
- Thread-local connections for safe multi-threaded access
- Indexed on `created_at`, `sentiment_label`, and `topic` for fast dashboard queries
- Provides aggregation methods: sentiment distribution, time series, throughput, top hashtags

**Design Decisions:**
- SQLite chosen for simplicity and zero-config deployment (no separate database server)
- WAL mode allows the dashboard to read while the consumer writes without blocking
- `INSERT OR IGNORE` prevents duplicate entries if messages are reprocessed

### 4. Dashboard (`dashboard/app.py`)

**Responsibility:** Real-time visualization of sentiment trends and pipeline metrics.

- Built with Streamlit for rapid UI development
- Plotly charts for interactive visualizations
- Auto-refreshes every 2 seconds (configurable)
- Sidebar filters for time window, topic, and sentiment type

**Design Decisions:**
- Streamlit chosen for its data-centric approach and zero-frontend-code requirement
- Reads directly from SQLite (shared volume) rather than Kafka to avoid coupling dashboard lifecycle to stream position
- Color-coded sentiment (green/red/gray) for immediate visual comprehension

### 5. Infrastructure

| Component | Image | Purpose |
|-----------|-------|---------|
| Zookeeper | `confluentinc/cp-zookeeper:7.5.0` | Kafka cluster coordination |
| Kafka | `confluentinc/cp-kafka:7.5.0` | Message broker |
| kafka-init | `confluentinc/cp-kafka:7.5.0` | One-shot topic creation |

## Data Flow

```
1. Producer generates tweet → JSON message
2. Message published to `raw-tweets` topic (key = topic name)
3. Kafka distributes across 3 partitions by key hash
4. Consumer polls messages in batches (up to 100 per poll)
5. Each tweet is analyzed: VADER scores + TextBlob scores → combined weighted score
6. Enriched tweet published to `analyzed-tweets` topic
7. Batch of enriched tweets inserted into SQLite
8. Dashboard polls SQLite every 2 seconds for fresh data
9. Visualizations update in real-time
```

## Message Schema

### Raw Tweet (Producer → Kafka)

```json
{
  "id": "uuid-v4",
  "text": "Tweet content with #hashtags",
  "username": "user_handle",
  "topic": "tech|sports|politics|entertainment|weather",
  "hashtags": ["#tech", "#coding"],
  "timestamp": "2026-06-21T10:30:00+00:00",
  "retweet_count": 42,
  "like_count": 150,
  "followers_count": 5000
}
```

### Analyzed Tweet (Consumer → Kafka/SQLite)

```json
{
  "id": "uuid-v4",
  "text": "Tweet content with #hashtags",
  "username": "user_handle",
  "topic": "tech",
  "hashtags": ["#tech", "#coding"],
  "tweet_timestamp": "2026-06-21T10:30:00+00:00",
  "retweet_count": 42,
  "like_count": 150,
  "vader_compound": 0.8402,
  "vader_pos": 0.45,
  "vader_neg": 0.0,
  "vader_neu": 0.55,
  "textblob_polarity": 0.6,
  "textblob_subjectivity": 0.8,
  "combined_score": 0.768,
  "sentiment_label": "positive"
}
```

## Scaling Strategy

### Horizontal Scaling (Consumers)

```
Partitions: 3 (raw-tweets topic)
Max parallel consumers: 3 (in same consumer group)

make scale N=3  →  Each consumer gets 1 partition
make scale N=2  →  One consumer gets 2 partitions, one gets 1
make scale N=1  →  Single consumer handles all 3 partitions
```

### Vertical Scaling

- **Producer rate:** Increase `PRODUCER_RATE` for higher throughput
- **Consumer batch size:** Increase `max_poll_records` and DB batch size
- **Kafka partitions:** Increase `KAFKA_NUM_PARTITIONS` (requires topic recreation)

### Production Scaling Considerations

For true production scale beyond this demo:
- Replace SQLite with PostgreSQL/TimescaleDB for concurrent write scaling
- Add Redis caching layer between dashboard and database
- Deploy Kafka cluster (3+ brokers) with replication factor 3
- Use Kubernetes for auto-scaling consumers based on consumer lag
- Add Schema Registry for message format evolution

## Technology Choices

| Component | Choice | Rationale |
|-----------|--------|-----------|
| Message Broker | Apache Kafka | High throughput, partitioned ordering, consumer groups |
| NLP (Primary) | VADER | Optimized for social media: handles emojis, slang, caps |
| NLP (Secondary) | TextBlob | Pattern-based complement, provides subjectivity |
| Storage | SQLite (WAL) | Zero-config, concurrent reads, sufficient for demo scale |
| Dashboard | Streamlit | Rapid development, built-in data widgets, auto-refresh |
| Visualization | Plotly | Interactive charts, good Streamlit integration |
| Containerization | Docker Compose | Single-command deployment, service orchestration |

## Reliability Features

- **Health checks:** Zookeeper and Kafka have readiness probes; services wait for dependencies
- **Graceful shutdown:** SIGTERM handlers flush buffers and close connections
- **Retry logic:** Producer retries failed sends (3 attempts); services restart on failure
- **Idempotent writes:** `INSERT OR IGNORE` prevents duplicate processing
- **WAL mode:** Database remains readable even during write operations
