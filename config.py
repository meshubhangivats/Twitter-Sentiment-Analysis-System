import os


# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "raw-tweets")
KAFKA_ANALYZED_TOPIC = os.getenv("KAFKA_ANALYZED_TOPIC", "analyzed-tweets")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "sentiment-analyzers")
KAFKA_NUM_PARTITIONS = int(os.getenv("KAFKA_NUM_PARTITIONS", "3"))
KAFKA_REPLICATION_FACTOR = int(os.getenv("KAFKA_REPLICATION_FACTOR", "1"))

# Producer Configuration
PRODUCER_RATE = float(os.getenv("PRODUCER_RATE", "10"))  # tweets per second
PRODUCER_BATCH_SIZE = int(os.getenv("PRODUCER_BATCH_SIZE", "16384"))
XQUIK_EXPORT_PATH = os.getenv("XQUIK_EXPORT_PATH", "")
XQUIK_EXPORT_LOOP = os.getenv("XQUIK_EXPORT_LOOP", "").lower() in {"1", "true", "yes"}

# Sentiment Analysis Configuration
SENTIMENT_POSITIVE_THRESHOLD = float(os.getenv("SENTIMENT_POSITIVE_THRESHOLD", "0.05"))
SENTIMENT_NEGATIVE_THRESHOLD = float(os.getenv("SENTIMENT_NEGATIVE_THRESHOLD", "-0.05"))
VADER_WEIGHT = float(os.getenv("VADER_WEIGHT", "0.7"))
TEXTBLOB_WEIGHT = float(os.getenv("TEXTBLOB_WEIGHT", "0.3"))

# Storage Configuration
SQLITE_DB_PATH = os.getenv("SQLITE_DB_PATH", "data/tweets.db")

# Dashboard Configuration
DASHBOARD_REFRESH_INTERVAL = int(os.getenv("DASHBOARD_REFRESH_INTERVAL", "2"))  # seconds
DASHBOARD_DEFAULT_WINDOW = int(os.getenv("DASHBOARD_DEFAULT_WINDOW", "30"))  # minutes
