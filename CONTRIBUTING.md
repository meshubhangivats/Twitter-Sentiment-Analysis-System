# Contributing

## Development Setup

1. Clone the repository
2. Create a virtual environment:
   ```bash
   python -m venv venv
   source venv/bin/activate
   ```
3. Install dependencies:
   ```bash
   make install
   ```
4. Start infrastructure:
   ```bash
   make infra-up
   make topics
   ```

## Code Style

- Follow PEP 8 conventions
- Use type hints for function signatures
- Keep modules focused and single-responsibility

## Adding a New Topic

To add a new tweet topic (e.g., "finance"):

1. Edit `producer/tweet_producer.py`
2. Add a new entry to `TOPICS_DATA` with:
   - `positive`, `negative`, `neutral` template lists
   - Entity list (e.g., `stocks`, `companies`)
   - `hashtags` list
3. Use `{entity_name}` and `{hashtag}` placeholders in templates

## Adding a New Sentiment Model

To add an additional NLP model:

1. Edit `consumer/sentiment_consumer.py`
2. Add the analysis call in `SentimentAnalyzer.analyze()`
3. Update the `combined_score` calculation with appropriate weights
4. Add new columns to the database schema in `storage/db.py`
5. Update `config.py` with any new thresholds or weights

## Testing

Run the pipeline locally and verify:
- Producer publishes to Kafka (check logs)
- Consumer processes and stores tweets (check SQLite)
- Dashboard displays live data (open http://localhost:8501)
