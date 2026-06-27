import os

import config


class TestConfig:
    def test_kafka_bootstrap_servers_default(self):
        assert config.KAFKA_BOOTSTRAP_SERVERS == os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )

    def test_kafka_raw_topic_default(self):
        assert config.KAFKA_RAW_TOPIC == "raw-tweets"

    def test_kafka_analyzed_topic_default(self):
        assert config.KAFKA_ANALYZED_TOPIC == "analyzed-tweets"

    def test_kafka_consumer_group_default(self):
        assert config.KAFKA_CONSUMER_GROUP == "sentiment-analyzers"

    def test_kafka_num_partitions_is_int(self):
        assert isinstance(config.KAFKA_NUM_PARTITIONS, int)
        assert config.KAFKA_NUM_PARTITIONS > 0

    def test_kafka_replication_factor_is_int(self):
        assert isinstance(config.KAFKA_REPLICATION_FACTOR, int)
        assert config.KAFKA_REPLICATION_FACTOR > 0

    def test_producer_rate_is_positive(self):
        assert isinstance(config.PRODUCER_RATE, float)
        assert config.PRODUCER_RATE > 0

    def test_sentiment_thresholds_are_valid(self):
        assert config.SENTIMENT_NEGATIVE_THRESHOLD < config.SENTIMENT_POSITIVE_THRESHOLD
        assert -1.0 <= config.SENTIMENT_NEGATIVE_THRESHOLD <= 1.0
        assert -1.0 <= config.SENTIMENT_POSITIVE_THRESHOLD <= 1.0

    def test_weights_sum_to_one(self):
        total = config.VADER_WEIGHT + config.TEXTBLOB_WEIGHT
        assert abs(total - 1.0) < 0.0001

    def test_vader_weight_in_range(self):
        assert 0.0 <= config.VADER_WEIGHT <= 1.0

    def test_textblob_weight_in_range(self):
        assert 0.0 <= config.TEXTBLOB_WEIGHT <= 1.0

    def test_sqlite_db_path_is_string(self):
        assert isinstance(config.SQLITE_DB_PATH, str)
        assert len(config.SQLITE_DB_PATH) > 0

    def test_dashboard_refresh_interval_is_positive(self):
        assert isinstance(config.DASHBOARD_REFRESH_INTERVAL, int)
        assert config.DASHBOARD_REFRESH_INTERVAL > 0

    def test_dashboard_default_window_is_positive(self):
        assert isinstance(config.DASHBOARD_DEFAULT_WINDOW, int)
        assert config.DASHBOARD_DEFAULT_WINDOW > 0
