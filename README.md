# Real-Time Twitter Sentiment Analysis Pipeline

A scalable real-time sentiment analysis pipeline that processes streaming social media data using Apache Kafka, NLP-based classification (VADER + TextBlob), and visualizes sentiment trends through an interactive Streamlit dashboard.

## Architecture

```
┌──────────────┐     ┌─────────────────┐     ┌────────────────────┐     ┌──────────────┐
│    Tweet     │────▶│  Kafka Topic:   │────▶│    Sentiment       │────▶│ Kafka Topic: │
│   Producer   │     │   raw-tweets    │     │    Consumer        │     │analyzed-tweets│
└──────────────┘     └─────────────────┘     └────────┬───────────┘     └──────────────┘
                                                      │
                                                      ▼
                                              ┌───────────────┐
                                              │    SQLite      │
                                              │   (WAL mode)   │
                                              └───────┬───────┘
                                                      │
                                                      ▼
                                              ┌───────────────┐
                                              │   Streamlit    │
                                              │   Dashboard    │
                                              └───────────────┘
```

## Features

- **High-throughput streaming** — Kafka-based message passing with configurable partitions and consumer groups
- **NLP sentiment analysis** — Weighted combination of VADER (optimized for social media) and TextBlob
- **Real-time dashboard** — Auto-refreshing Streamlit UI with Plotly charts
- **Scalable design** — Horizontal scaling via Kafka consumer groups and partitioned topics
- **Simulated data source** — Realistic tweet generation across 5 topics with no API keys required

## Prerequisites

- Python 3.10+
- Docker and Docker Compose
- pip

## Quick Start

The entire stack is fully containerized. A single command starts everything:

```bash
# Start the full pipeline
make up

# Dashboard available at http://localhost:8501
```

That's it. Docker Compose handles Kafka, topic creation, the producer, consumer, and dashboard.

### Other Commands

```bash
make logs           # Follow all service logs
make ps             # Check service status
make scale N=3      # Scale consumers horizontally
make down           # Stop and tear down everything
```

## Project Structure

```
twitter-sentiment-analysis/
├── docker-compose.yml          # Full stack orchestration
├── Dockerfile                  # Python service image
├── Makefile                    # One-command operations
├── requirements.txt            # Python dependencies
├── config.py                   # Centralized configuration (env vars)
├── producer/
│   └── tweet_producer.py       # Simulated tweet generator + Kafka producer
├── consumer/
│   └── sentiment_consumer.py   # Kafka consumer + VADER/TextBlob analysis
├── storage/
│   └── db.py                   # SQLite storage layer (WAL mode)
├── dashboard/
│   └── app.py                  # Streamlit real-time dashboard
├── utils/
│   └── logger.py               # Structured JSON logging
└── scripts/
    └── setup_topics.sh         # Kafka topic creation script
```

## Configuration

All settings are configurable via environment variables (see `config.py`):

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_RAW_TOPIC` | `raw-tweets` | Topic for raw tweets |
| `KAFKA_ANALYZED_TOPIC` | `analyzed-tweets` | Topic for analyzed tweets |
| `KAFKA_CONSUMER_GROUP` | `sentiment-analyzers` | Consumer group ID |
| `PRODUCER_RATE` | `10` | Tweets generated per second |
| `PRODUCER_SOURCE_CSV` | empty | Optional CSV source for replaying real tweet exports |
| `SENTIMENT_POSITIVE_THRESHOLD` | `0.05` | Score above = positive |
| `SENTIMENT_NEGATIVE_THRESHOLD` | `-0.05` | Score below = negative |
| `VADER_WEIGHT` | `0.7` | Weight for VADER score |
| `TEXTBLOB_WEIGHT` | `0.3` | Weight for TextBlob score |
| `SQLITE_DB_PATH` | `data/tweets.db` | Database file path |
| `DASHBOARD_REFRESH_INTERVAL` | `2` | Dashboard refresh (seconds) |

### Replay a CSV Export

By default, the producer generates simulated tweets so the stack runs without API keys.
Place the CSV in `data/`, then set `PRODUCER_SOURCE_CSV` to replay it instead:

```bash
PRODUCER_SOURCE_CSV=/app/data/tweetclaw-export.csv make up
```

The producer accepts a tweet text column named `text`, `tweet`, `content`, or
`full_text`. Optional metadata columns include `username`, `topic`, `created_at`,
`retweet_count`, `like_count`, and `followers_count`.

## Makefile Commands

| Command | Description |
|---------|-------------|
| `make help` | Show all available commands |
| `make build` | Build all Docker images |
| `make up` | Start the entire pipeline |
| `make down` | Stop and remove all containers/volumes |
| `make ps` | Show status of all services |
| `make logs` | Follow logs from all services |
| `make logs-producer` | Follow producer logs only |
| `make logs-consumer` | Follow consumer logs only |
| `make logs-dashboard` | Follow dashboard logs only |
| `make scale N=3` | Scale consumers horizontally |
| `make restart` | Restart all services |
| `make clean` | Remove containers, volumes, and images |

## Scaling

To scale the consumer horizontally:

```bash
make scale N=3

# Kafka will automatically distribute partitions across consumers
```

The 3 partitions on `raw-tweets` allow up to 3 parallel consumer instances in the same group.

## Sentiment Scoring

The pipeline uses a weighted combination of two NLP models:

- **VADER** (70% weight) — Rule-based, optimized for social media text, handles emojis, slang, and punctuation emphasis
- **TextBlob** (30% weight) — Pattern-based, provides polarity and subjectivity scores

**Classification thresholds:**
- Combined score > 0.05 → **Positive**
- Combined score < -0.05 → **Negative**
- Otherwise → **Neutral**

## Dashboard

The Streamlit dashboard (http://localhost:8501) displays:

1. **Metrics** — Total tweets, current throughput, positive/negative percentages
2. **Sentiment distribution** — Donut chart of positive/negative/neutral split
3. **Sentiment over time** — Line chart tracking sentiment trends per minute
4. **Throughput** — Bar chart showing tweets processed per minute
5. **Top hashtags** — Most frequent hashtags in the time window
6. **Topic distribution** — Tweet volume by topic category
7. **Recent tweets** — Color-coded table with sentiment labels and scores

## Teardown

```bash
make down    # Stop all containers and remove volumes
make clean   # Also remove built images
```
