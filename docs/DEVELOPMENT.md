# Development Guide

This guide covers setting up a local development environment, running individual components, debugging, and extending the pipeline.

## Table of Contents

- [Prerequisites](#prerequisites)
- [Local Development Setup](#local-development-setup)
- [Running Components Individually](#running-components-individually)
- [Development Workflow](#development-workflow)
- [Code Organization](#code-organization)
- [Debugging](#debugging)
- [Extending the Pipeline](#extending-the-pipeline)

---

## Prerequisites

- Python 3.10+ (3.11 recommended)
- Docker and Docker Compose v2
- Git
- A terminal (bash/zsh)
- 4GB+ available RAM

### Recommended Tools

- **IDE:** VS Code or PyCharm with Python extension
- **DB Browser:** [DB Browser for SQLite](https://sqlitebrowser.org/) for inspecting stored tweets
- **Kafka UI:** [Kafdrop](https://github.com/obsidiandynamics/kafdrop) or [AKHQ](https://github.com/tchiotludo/akhq) for topic inspection

---

## Local Development Setup

### 1. Clone and Set Up Virtual Environment

```bash
git clone https://github.com/your-org/twitter-sentiment-analysis.git
cd twitter-sentiment-analysis

# Create virtual environment
python -m venv venv
source venv/bin/activate  # Linux/macOS
# or: venv\Scripts\activate  # Windows

# Install dependencies
pip install -r requirements.txt

# Install dev dependencies
pip install -r requirements-dev.txt

# Download TextBlob corpora
python -m textblob.download_corpora
```

### 2. Start Infrastructure (Kafka + Zookeeper Only)

```bash
# Start only Kafka and Zookeeper (not the app services)
docker compose up -d zookeeper kafka kafka-init

# Wait for Kafka to be ready (check health)
docker compose ps

# Verify topics are created
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

### 3. Run Services Locally

With Kafka running in Docker, run the Python services directly for faster iteration:

```bash
# Terminal 1: Start the producer
python producer/tweet_producer.py

# Terminal 2: Start the consumer
python consumer/sentiment_consumer.py

# Terminal 3: Start the dashboard
streamlit run dashboard/app.py
```

**Note:** When running locally (outside Docker), the default `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` works because Kafka exposes port 9092 to the host.

---

## Running Components Individually

### Producer Only

```bash
# Default rate (10 tweets/sec)
python producer/tweet_producer.py

# Custom rate via environment variable
PRODUCER_RATE=50 python producer/tweet_producer.py
```

### Consumer Only

```bash
# Ensure data/ directory exists
mkdir -p data

# Run consumer (will create/connect to SQLite DB)
python consumer/sentiment_consumer.py
```

### Dashboard Only

```bash
# Requires SQLite DB to exist with data
streamlit run dashboard/app.py --server.port 8501

# With custom settings
DASHBOARD_REFRESH_INTERVAL=5 DASHBOARD_DEFAULT_WINDOW=60 streamlit run dashboard/app.py
```

---

## Development Workflow

### Making Changes

1. **Create a feature branch:**
   ```bash
   git checkout -b feature/your-feature-name
   ```

2. **Make your changes** — edit the relevant files

3. **Run linting:**
   ```bash
   make lint        # Check for issues
   make format      # Auto-fix formatting
   ```

4. **Run tests:**
   ```bash
   make test        # Run full test suite
   make test-unit   # Run only unit tests
   ```

5. **Test with Docker:**
   ```bash
   make build       # Rebuild images with your changes
   make up          # Start the full stack
   make logs        # Verify everything works
   ```

6. **Commit and push:**
   ```bash
   git add .
   git commit -m "feat: description of your change"
   git push origin feature/your-feature-name
   ```

### Commit Message Convention

Follow [Conventional Commits](https://www.conventionalcommits.org/):

```
feat: add new weather topic templates
fix: resolve consumer batch flush race condition
docs: update deployment guide for K8s
refactor: extract sentiment scoring to separate module
test: add unit tests for TweetGenerator
chore: update kafka-python to 2.1.0
```

---

## Code Organization

```
twitter-sentiment-analysis/
├── config.py                  # All configuration (env vars with defaults)
├── producer/
│   ├── __init__.py
│   └── tweet_producer.py      # TweetGenerator + TweetProducer classes
├── consumer/
│   ├── __init__.py
│   └── sentiment_consumer.py  # SentimentAnalyzer + SentimentConsumer classes
├── storage/
│   ├── __init__.py
│   └── db.py                  # TweetDatabase class (SQLite DAL)
├── dashboard/
│   ├── __init__.py
│   └── app.py                 # Streamlit application
├── utils/
│   ├── __init__.py
│   └── logger.py              # JSON structured logging
├── tests/
│   ├── __init__.py
│   ├── conftest.py            # Shared fixtures
│   ├── test_producer.py       # Producer unit tests
│   ├── test_consumer.py       # Consumer/analyzer unit tests
│   ├── test_storage.py        # Database unit tests
│   └── test_config.py         # Configuration tests
├── docs/                      # Documentation
├── scripts/                   # Utility scripts
└── .github/                   # CI/CD and templates
```

### Key Design Principles

- **Single responsibility:** Each module handles one concern
- **Configuration via environment:** All settings in `config.py`, overridable via env vars
- **Graceful lifecycle:** All services handle SIGTERM for clean shutdown
- **Structured logging:** JSON format for machine-parseable logs
- **Batch processing:** Efficient I/O via batched writes and polls

---

## Debugging

### Common Issues

#### Producer can't connect to Kafka

```
kafka.errors.NoBrokersAvailable: NoBrokersAvailable
```

**Fix:** Ensure Kafka is running and healthy:
```bash
docker compose ps kafka
# If not healthy, check logs:
docker compose logs kafka
```

#### Consumer not receiving messages

**Check:**
1. Topics exist: `docker exec kafka kafka-topics --list --bootstrap-server localhost:9092`
2. Producer is running and sending: `make logs-producer`
3. Consumer group offset: 
   ```bash
   docker exec kafka kafka-consumer-groups \
     --bootstrap-server localhost:9092 \
     --group sentiment-analyzers --describe
   ```

#### Dashboard shows "Waiting for data..."

**Check:**
1. SQLite file exists: `ls -la data/tweets.db`
2. Data is present: `sqlite3 data/tweets.db "SELECT COUNT(*) FROM tweets;"`
3. Consumer is storing data: `make logs-consumer`

### Inspecting Kafka Messages

```bash
# Read from raw-tweets topic
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic raw-tweets \
  --from-beginning \
  --max-messages 5

# Read from analyzed-tweets topic
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic analyzed-tweets \
  --from-beginning \
  --max-messages 5
```

### Inspecting the Database

```bash
# Open SQLite shell
sqlite3 data/tweets.db

# Useful queries
.headers on
.mode column

-- Recent tweets
SELECT username, topic, sentiment_label, combined_score, created_at
FROM tweets ORDER BY created_at DESC LIMIT 10;

-- Sentiment distribution
SELECT sentiment_label, COUNT(*) as count
FROM tweets GROUP BY sentiment_label;

-- Average score by topic
SELECT topic, AVG(combined_score) as avg_score, COUNT(*) as count
FROM tweets GROUP BY topic;
```

### Enabling Debug Logging

Set log level via environment:

```bash
LOG_LEVEL=DEBUG python producer/tweet_producer.py
```

---

## Extending the Pipeline

### Adding a New Tweet Topic

1. Edit `producer/tweet_producer.py`
2. Add entry to `TOPICS_DATA`:

```python
"finance": {
    "positive": [
        "Market rally today! {stock} up 5% on earnings beat. {hashtag}",
        # ... more templates
    ],
    "negative": [...],
    "neutral": [...],
    "stocks": ["AAPL", "TSLA", "NVDA", "MSFT"],
    "hashtags": ["#stocks", "#finance", "#wallstreet", "#trading"],
}
```

3. Add the format call in `generate_tweet()`:
```python
elif topic == "finance":
    text = template.format(stock=random.choice(topic_data["stocks"]), hashtag=hashtag)
```

4. Update dashboard topic filter in `dashboard/app.py`

### Adding a New Sentiment Model

1. Install the new library: add to `requirements.txt`
2. Edit `consumer/sentiment_consumer.py`:

```python
class SentimentAnalyzer:
    def __init__(self):
        self.vader = SentimentIntensityAnalyzer()
        self.new_model = YourModel()  # Add new model
        # Adjust weights to sum to 1.0
        self.vader_weight = 0.5
        self.textblob_weight = 0.2
        self.new_model_weight = 0.3

    def analyze(self, text: str) -> dict:
        # ... existing analysis ...
        new_score = self.new_model.predict(text)
        combined_score = (
            self.vader_weight * vader_scores["compound"]
            + self.textblob_weight * textblob_polarity
            + self.new_model_weight * new_score
        )
```

3. Add new columns to `storage/db.py` schema
4. Update `config.py` with new weight variables

### Adding a New Dashboard Visualization

Edit `dashboard/app.py`:

```python
# Add a new chart section
st.subheader("Your New Chart")
data = db.your_new_query(minutes=time_window)
if data:
    df = pd.DataFrame(data)
    fig = px.your_chart_type(df, ...)
    st.plotly_chart(fig, use_container_width=True)
```

### Replacing SQLite with PostgreSQL

1. Install `psycopg2-binary` (add to requirements.txt)
2. Create a new `storage/postgres_db.py` implementing the same interface as `TweetDatabase`
3. Update `config.py` with PostgreSQL connection settings
4. Update imports in `consumer/sentiment_consumer.py` and `dashboard/app.py`
