import json
import signal
import sys
import time

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
from textblob import TextBlob

sys.path.insert(0, ".")
import config
from storage.db import TweetDatabase
from utils.logger import get_logger

logger = get_logger("sentiment-consumer")


class SentimentAnalyzer:
    def __init__(self):
        self.vader = SentimentIntensityAnalyzer()
        self.positive_threshold = config.SENTIMENT_POSITIVE_THRESHOLD
        self.negative_threshold = config.SENTIMENT_NEGATIVE_THRESHOLD
        self.vader_weight = config.VADER_WEIGHT
        self.textblob_weight = config.TEXTBLOB_WEIGHT

    def analyze(self, text: str) -> dict:
        # VADER analysis
        vader_scores = self.vader.polarity_scores(text)

        # TextBlob analysis
        blob = TextBlob(text)
        textblob_polarity = blob.sentiment.polarity
        textblob_subjectivity = blob.sentiment.subjectivity

        # Combined score (weighted average)
        combined_score = (
            self.vader_weight * vader_scores["compound"]
            + self.textblob_weight * textblob_polarity
        )

        # Classification
        if combined_score > self.positive_threshold:
            label = "positive"
        elif combined_score < self.negative_threshold:
            label = "negative"
        else:
            label = "neutral"

        return {
            "vader_compound": vader_scores["compound"],
            "vader_pos": vader_scores["pos"],
            "vader_neg": vader_scores["neg"],
            "vader_neu": vader_scores["neu"],
            "textblob_polarity": textblob_polarity,
            "textblob_subjectivity": textblob_subjectivity,
            "combined_score": combined_score,
            "sentiment_label": label,
        }


class SentimentConsumer:
    def __init__(self):
        self.analyzer = SentimentAnalyzer()
        self.db = TweetDatabase()
        self.running = False
        self.consumer = None
        self.producer = None
        self._setup_kafka()
        self._setup_signals()

    def _setup_kafka(self):
        self.consumer = KafkaConsumer(
            config.KAFKA_RAW_TOPIC,
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            group_id=config.KAFKA_CONSUMER_GROUP,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="latest",
            enable_auto_commit=True,
            auto_commit_interval_ms=5000,
            max_poll_records=100,
        )

        self.producer = KafkaProducer(
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
        )

        logger.info("Kafka consumer and producer connected")

    def _setup_signals(self):
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, signum, frame):
        logger.info("Shutdown signal received, stopping consumer...")
        self.running = False

    def _process_tweet(self, tweet: dict) -> dict:
        sentiment = self.analyzer.analyze(tweet["text"])
        enriched = {**tweet, **sentiment, "tweet_timestamp": tweet.get("timestamp", "")}
        return enriched

    def run(self):
        self.running = True
        processed_count = 0
        batch = []
        batch_size = 50
        last_flush = time.time()

        logger.info("Starting sentiment analysis consumer...")

        try:
            while self.running:
                messages = self.consumer.poll(timeout_ms=1000, max_records=100)

                for topic_partition, records in messages.items():
                    for record in records:
                        tweet = record.value
                        enriched = self._process_tweet(tweet)
                        batch.append(enriched)

                        # Publish enriched tweet to analyzed topic
                        self.producer.send(
                            config.KAFKA_ANALYZED_TOPIC,
                            key=enriched.get("topic"),
                            value=enriched,
                        )

                        processed_count += 1

                # Flush batch to DB periodically
                if batch and (len(batch) >= batch_size or time.time() - last_flush > 2):
                    self.db.insert_tweets_batch(batch)
                    logger.info(f"Batch stored: {len(batch)} tweets (total: {processed_count})")
                    batch = []
                    last_flush = time.time()

        except KafkaError as e:
            logger.error(f"Kafka error: {e}")
        finally:
            # Flush remaining batch
            if batch:
                self.db.insert_tweets_batch(batch)

            self.consumer.close()
            self.producer.flush()
            self.producer.close()
            self.db.close()
            logger.info(f"Consumer stopped. Total processed: {processed_count}")


if __name__ == "__main__":
    consumer = SentimentConsumer()
    consumer.run()
