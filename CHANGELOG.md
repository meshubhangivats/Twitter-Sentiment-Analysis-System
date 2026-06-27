# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [1.0.0] - 2026-06-21

### Added
- Fully containerized pipeline with Docker Compose
- Simulated tweet producer generating realistic tweets across 5 topics (tech, sports, politics, entertainment, weather)
- Kafka-based message streaming with 3 partitions for horizontal scalability
- Sentiment analysis consumer using VADER + TextBlob weighted scoring
- SQLite storage layer with WAL mode for concurrent read/write
- Real-time Streamlit dashboard with Plotly visualizations
- Sentiment distribution (donut chart)
- Sentiment over time (line chart)
- Throughput metrics (bar chart)
- Top hashtags (horizontal bar chart)
- Topic distribution breakdown
- Recent tweets table with color-coded sentiment labels
- Sidebar filters for time window, topic, and sentiment
- Consumer horizontal scaling via `make scale N=3`
- Structured JSON logging across all services
- Graceful shutdown handling for producer and consumer
- Health checks for Zookeeper and Kafka readiness
- Automatic Kafka topic creation via init container
