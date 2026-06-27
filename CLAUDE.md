# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
# Full stack (Docker)
make up                  # Start entire pipeline (Kafka + Producer + Consumer + Dashboard)
make down                # Stop and remove all containers/volumes
make logs                # Follow all service logs
make scale N=3           # Scale consumers horizontally

# Local dev (infrastructure only)
make infra-up            # Start Kafka + Zookeeper only (for local dev against localhost:9092)
make install-dev         # Install all Python deps including dev tools

# Testing
make test                # Run all tests (pytest tests/ -v)
make test-unit           # Run only unit tests (excludes integration marked tests)
pytest tests/test_consumer.py -v              # Run a single test file
pytest tests/test_consumer.py::TestSentimentAnalyzer::test_analyze_positive_text -v  # Single test

# Linting & formatting
make lint                # ruff check .
make format              # ruff format + ruff check --fix
make check               # format-check + lint + tests with coverage (CI equivalent)

# Coverage
make test-cov            # Tests with coverage report (HTML in htmlcov/)
```

## Architecture

Streaming pipeline with four components connected via Kafka:

1. **Producer** (`producer/tweet_producer.py`) — Generates simulated tweets across 5 topics (tech, sports, politics, entertainment, weather) at a configurable rate. Publishes to `raw-tweets` Kafka topic, keyed by topic name.

2. **Consumer** (`consumer/sentiment_consumer.py`) — Reads from `raw-tweets`, runs VADER+TextBlob weighted sentiment analysis, writes enriched tweets to both `analyzed-tweets` topic and SQLite. Batches DB writes (50 records or 2s flush interval).

3. **Storage** (`storage/db.py`) — SQLite in WAL mode with thread-local connections. Provides query methods for dashboard (sentiment distribution, time series, throughput, top hashtags, topic distribution).

4. **Dashboard** (`dashboard/app.py`) — Streamlit app reading directly from SQLite. Auto-refreshes via `st.rerun()` on a configurable interval.

Data flow: Producer -> Kafka(`raw-tweets`) -> Consumer -> Kafka(`analyzed-tweets`) + SQLite -> Dashboard

## Key Design Decisions

- **No API keys needed** — Producer generates synthetic tweets (no Twitter API dependency)
- **All configuration via environment variables** — Centralized in `config.py`, no .env file loading at runtime
- **Imports use `sys.path.insert(0, ".")`** — All components expect to run from repo root; pytest is configured with `pythonpath = ["."]`
- **Consumer is both consumer and producer** — It reads from `raw-tweets` and publishes enriched data to `analyzed-tweets`
- **Horizontal scaling** — `raw-tweets` has 3 partitions; up to 3 consumers in the same group can run in parallel

## Linting Configuration

Ruff with line length 120, targeting Python 3.11. Rules: pycodestyle, pyflakes, isort, flake8-bugbear, pyupgrade. E501 (line length) is ignored since the formatter handles it.

## CI Pipeline

GitHub Actions (`.github/workflows/ci.yml`): lint -> test (with coverage) -> docker build -> integration test (full docker-compose stack verifying end-to-end data flow).
