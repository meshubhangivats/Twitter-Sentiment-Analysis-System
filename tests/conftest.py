import os
import tempfile

import pytest

from storage.db import TweetDatabase
from producer.tweet_producer import TweetGenerator
from consumer.sentiment_consumer import SentimentAnalyzer


@pytest.fixture
def tmp_db(tmp_path):
    """Create a temporary database for testing."""
    db_path = str(tmp_path / "test_tweets.db")
    db = TweetDatabase(db_path=db_path)
    yield db
    db.close()


@pytest.fixture
def tweet_generator():
    """Create a TweetGenerator instance."""
    return TweetGenerator()


@pytest.fixture
def sentiment_analyzer():
    """Create a SentimentAnalyzer instance."""
    return SentimentAnalyzer()


@pytest.fixture
def sample_tweet(tweet_generator):
    """Generate a single sample tweet."""
    return tweet_generator.generate_tweet()


@pytest.fixture
def sample_tweets(tweet_generator):
    """Generate a batch of sample tweets."""
    return [tweet_generator.generate_tweet() for _ in range(20)]


@pytest.fixture
def analyzed_tweet(sample_tweet, sentiment_analyzer):
    """Generate a tweet with sentiment analysis applied."""
    sentiment = sentiment_analyzer.analyze(sample_tweet["text"])
    return {**sample_tweet, **sentiment, "tweet_timestamp": sample_tweet["timestamp"]}


@pytest.fixture
def analyzed_tweets(sample_tweets, sentiment_analyzer):
    """Generate a batch of tweets with sentiment analysis applied."""
    results = []
    for tweet in sample_tweets:
        sentiment = sentiment_analyzer.analyze(tweet["text"])
        enriched = {**tweet, **sentiment, "tweet_timestamp": tweet["timestamp"]}
        results.append(enriched)
    return results
