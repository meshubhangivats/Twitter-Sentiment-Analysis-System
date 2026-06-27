# API Reference

This document describes the data schemas, message formats, database schema, and internal module APIs used by the pipeline.

## Table of Contents

- [Kafka Message Schemas](#kafka-message-schemas)
- [Database Schema](#database-schema)
- [Module APIs](#module-apis)
- [Configuration Reference](#configuration-reference)

---

## Kafka Message Schemas

### Topic: `raw-tweets`

**Producer:** `TweetProducer`  
**Consumer:** `SentimentConsumer`  
**Key:** Topic category (string) — ensures partition affinity per topic  
**Value:** JSON object

| Field | Type | Description | Example |
|-------|------|-------------|---------|
| `id` | string (UUID v4) | Unique tweet identifier | `"a1b2c3d4-..."` |
| `text` | string | Tweet content with hashtags | `"Love the new update! #tech"` |
| `username` | string | Simulated user handle | `"techie_mike"` |
| `topic` | string | Category: tech, sports, politics, entertainment, weather | `"tech"` |
| `hashtags` | array[string] | Extracted hashtags | `["#tech", "#coding"]` |
| `timestamp` | string (ISO 8601) | Generation timestamp (UTC) | `"2026-06-21T10:30:00+00:00"` |
| `retweet_count` | integer | Simulated retweet count (0-500) | `42` |
| `like_count` | integer | Simulated like count (0-2000) | `150` |
| `followers_count` | integer | Simulated follower count (100-100000) | `5000` |

**Example:**
```json
{
  "id": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "text": "Just upgraded to the new Python 3.13 and it's absolutely incredible! #tech #coding",
  "username": "dev_guru",
  "topic": "tech",
  "hashtags": ["#tech", "#coding"],
  "timestamp": "2026-06-21T10:30:00.123456+00:00",
  "retweet_count": 87,
  "like_count": 432,
  "followers_count": 12500
}
```

---

### Topic: `analyzed-tweets`

**Producer:** `SentimentConsumer`  
**Consumer:** (Available for downstream services)  
**Key:** Topic category (string)  
**Value:** JSON object (raw tweet fields + sentiment fields)

All fields from `raw-tweets` plus:

| Field | Type | Description | Range |
|-------|------|-------------|-------|
| `tweet_timestamp` | string | Original tweet timestamp | ISO 8601 |
| `vader_compound` | float | VADER compound score | [-1.0, 1.0] |
| `vader_pos` | float | VADER positive proportion | [0.0, 1.0] |
| `vader_neg` | float | VADER negative proportion | [0.0, 1.0] |
| `vader_neu` | float | VADER neutral proportion | [0.0, 1.0] |
| `textblob_polarity` | float | TextBlob polarity | [-1.0, 1.0] |
| `textblob_subjectivity` | float | TextBlob subjectivity | [0.0, 1.0] |
| `combined_score` | float | Weighted combined score | [-1.0, 1.0] |
| `sentiment_label` | string | Classification result | `"positive"`, `"negative"`, `"neutral"` |

**Score Calculation:**
```
combined_score = (VADER_WEIGHT * vader_compound) + (TEXTBLOB_WEIGHT * textblob_polarity)

Classification:
  combined_score > SENTIMENT_POSITIVE_THRESHOLD  → "positive"
  combined_score < SENTIMENT_NEGATIVE_THRESHOLD  → "negative"
  otherwise                                       → "neutral"
```

**Example:**
```json
{
  "id": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "text": "Just upgraded to the new Python 3.13 and it's absolutely incredible! #tech #coding",
  "username": "dev_guru",
  "topic": "tech",
  "hashtags": ["#tech", "#coding"],
  "tweet_timestamp": "2026-06-21T10:30:00.123456+00:00",
  "retweet_count": 87,
  "like_count": 432,
  "vader_compound": 0.8402,
  "vader_pos": 0.398,
  "vader_neg": 0.0,
  "vader_neu": 0.602,
  "textblob_polarity": 0.65,
  "textblob_subjectivity": 0.75,
  "combined_score": 0.783,
  "sentiment_label": "positive"
}
```

---

## Database Schema

### Table: `tweets`

```sql
CREATE TABLE tweets (
    id TEXT PRIMARY KEY,                    -- UUID from producer
    text TEXT NOT NULL,                     -- Tweet content
    username TEXT NOT NULL,                 -- User handle
    topic TEXT NOT NULL,                    -- Category
    hashtags TEXT,                          -- Comma-separated hashtags
    tweet_timestamp TEXT NOT NULL,          -- Original generation timestamp
    retweet_count INTEGER DEFAULT 0,       -- Simulated metric
    like_count INTEGER DEFAULT 0,          -- Simulated metric
    vader_compound REAL,                   -- VADER compound [-1, 1]
    vader_pos REAL,                        -- VADER positive [0, 1]
    vader_neg REAL,                        -- VADER negative [0, 1]
    vader_neu REAL,                        -- VADER neutral [0, 1]
    textblob_polarity REAL,               -- TextBlob polarity [-1, 1]
    textblob_subjectivity REAL,           -- TextBlob subjectivity [0, 1]
    combined_score REAL,                   -- Weighted combined score
    sentiment_label TEXT,                  -- "positive"/"negative"/"neutral"
    created_at TEXT DEFAULT CURRENT_TIMESTAMP  -- DB insertion timestamp (UTC)
);
```

### Indexes

```sql
CREATE INDEX idx_created_at ON tweets(created_at);   -- Time-range queries
CREATE INDEX idx_sentiment ON tweets(sentiment_label); -- Sentiment filtering
CREATE INDEX idx_topic ON tweets(topic);             -- Topic filtering
```

### PRAGMA Settings

```sql
PRAGMA journal_mode=WAL;      -- Write-Ahead Logging for concurrent access
PRAGMA synchronous=NORMAL;    -- Balance durability and performance
```

---

## Module APIs

### `producer.tweet_producer.TweetGenerator`

Generates simulated tweets with realistic content.

```python
class TweetGenerator:
    def generate_tweet(self) -> dict:
        """
        Generate a single simulated tweet.

        Returns:
            dict with keys: id, text, username, topic, hashtags,
            timestamp, retweet_count, like_count, followers_count
        """
```

### `producer.tweet_producer.TweetProducer`

Kafka producer that streams generated tweets.

```python
class TweetProducer:
    def __init__(self):
        """Initialize Kafka producer and signal handlers."""

    def run(self, rate: float = None):
        """
        Start producing tweets at the given rate.

        Args:
            rate: Tweets per second (default: config.PRODUCER_RATE)

        Runs until SIGINT/SIGTERM is received.
        """
```

### `consumer.sentiment_consumer.SentimentAnalyzer`

Performs dual-model sentiment analysis.

```python
class SentimentAnalyzer:
    def __init__(self):
        """Initialize VADER and configure thresholds from config."""

    def analyze(self, text: str) -> dict:
        """
        Analyze sentiment of text using VADER + TextBlob.

        Args:
            text: The text to analyze

        Returns:
            dict with keys: vader_compound, vader_pos, vader_neg, vader_neu,
            textblob_polarity, textblob_subjectivity, combined_score, sentiment_label
        """
```

### `consumer.sentiment_consumer.SentimentConsumer`

Kafka consumer that processes and stores analyzed tweets.

```python
class SentimentConsumer:
    def __init__(self):
        """Initialize Kafka consumer/producer, DB connection, and signal handlers."""

    def run(self):
        """
        Start consuming and processing tweets.

        Polls Kafka, analyzes sentiment, batches to DB, and republishes.
        Runs until SIGINT/SIGTERM is received.
        """
```

### `storage.db.TweetDatabase`

SQLite data access layer with thread-safe connections.

```python
class TweetDatabase:
    def __init__(self, db_path: str = None):
        """
        Initialize database with WAL mode.

        Args:
            db_path: Path to SQLite file (default: config.SQLITE_DB_PATH)
        """

    def insert_tweet(self, tweet: dict):
        """Insert a single analyzed tweet. Ignores duplicates."""

    def insert_tweets_batch(self, tweets: list):
        """Insert a batch of analyzed tweets. Ignores duplicates."""

    def get_recent_tweets(self, limit: int = 50) -> list:
        """Get most recent tweets, ordered by created_at DESC."""

    def get_sentiment_distribution(self, minutes: int = 30) -> dict:
        """
        Get sentiment label counts within time window.

        Returns:
            {"positive": N, "negative": N, "neutral": N}
        """

    def get_sentiment_over_time(self, minutes: int = 30, interval_seconds: int = 60) -> list:
        """
        Get sentiment counts grouped by minute and label.

        Returns:
            [{"time_bucket": "2026-06-21 10:30", "sentiment_label": "positive", "count": 5}, ...]
        """

    def get_throughput_stats(self, minutes: int = 30) -> list:
        """
        Get tweet count per minute.

        Returns:
            [{"time_bucket": "2026-06-21 10:30", "count": 42}, ...]
        """

    def get_top_terms(self, minutes: int = 30, n: int = 15) -> list:
        """
        Get most frequent hashtags within time window.

        Returns:
            [("#tech", 45), ("#coding", 32), ...]
        """

    def get_total_count(self) -> int:
        """Get total number of tweets in database."""

    def get_topic_distribution(self, minutes: int = 30) -> dict:
        """
        Get tweet counts by topic within time window.

        Returns:
            {"tech": 50, "sports": 42, ...}
        """

    def close(self):
        """Close the database connection."""
```

### `utils.logger.get_logger`

Structured JSON logger factory.

```python
def get_logger(name: str, level: str = "INFO") -> logging.Logger:
    """
    Create a logger with JSON-formatted output to stdout.

    Args:
        name: Logger name (appears in "logger" field of JSON output)
        level: Log level (DEBUG, INFO, WARNING, ERROR, CRITICAL)

    Returns:
        Configured logging.Logger instance
    """
```

---

## Configuration Reference

All settings are defined in `config.py` and configurable via environment variables.

### Kafka Settings

| Variable | Type | Default | Description |
|----------|------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | str | `localhost:9092` | Broker connection string |
| `KAFKA_RAW_TOPIC` | str | `raw-tweets` | Input topic for raw tweets |
| `KAFKA_ANALYZED_TOPIC` | str | `analyzed-tweets` | Output topic for enriched tweets |
| `KAFKA_CONSUMER_GROUP` | str | `sentiment-analyzers` | Consumer group identifier |
| `KAFKA_NUM_PARTITIONS` | int | `3` | Topic partition count |
| `KAFKA_REPLICATION_FACTOR` | int | `1` | Topic replication factor |

### Producer Settings

| Variable | Type | Default | Description |
|----------|------|---------|-------------|
| `PRODUCER_RATE` | float | `10` | Tweets generated per second |
| `PRODUCER_BATCH_SIZE` | int | `16384` | Kafka producer batch size (bytes) |

### Sentiment Settings

| Variable | Type | Default | Description |
|----------|------|---------|-------------|
| `SENTIMENT_POSITIVE_THRESHOLD` | float | `0.05` | Score above → positive |
| `SENTIMENT_NEGATIVE_THRESHOLD` | float | `-0.05` | Score below → negative |
| `VADER_WEIGHT` | float | `0.7` | Weight for VADER in combined score |
| `TEXTBLOB_WEIGHT` | float | `0.3` | Weight for TextBlob in combined score |

### Storage Settings

| Variable | Type | Default | Description |
|----------|------|---------|-------------|
| `SQLITE_DB_PATH` | str | `data/tweets.db` | Path to SQLite database file |

### Dashboard Settings

| Variable | Type | Default | Description |
|----------|------|---------|-------------|
| `DASHBOARD_REFRESH_INTERVAL` | int | `2` | Auto-refresh interval (seconds) |
| `DASHBOARD_DEFAULT_WINDOW` | int | `30` | Default time window for queries (minutes) |
