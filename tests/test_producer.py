import uuid
from datetime import datetime

from producer.tweet_producer import TweetGenerator, TOPICS_DATA, USERNAMES


class TestTweetGenerator:
    def test_generate_tweet_returns_dict(self, tweet_generator):
        tweet = tweet_generator.generate_tweet()
        assert isinstance(tweet, dict)

    def test_generate_tweet_has_required_fields(self, tweet_generator):
        tweet = tweet_generator.generate_tweet()
        required_fields = [
            "id", "text", "username", "topic",
            "hashtags", "timestamp", "retweet_count",
            "like_count", "followers_count",
        ]
        for field in required_fields:
            assert field in tweet, f"Missing field: {field}"

    def test_generate_tweet_id_is_valid_uuid(self, tweet_generator):
        tweet = tweet_generator.generate_tweet()
        uuid.UUID(tweet["id"])  # Raises ValueError if invalid

    def test_generate_tweet_topic_is_valid(self, tweet_generator):
        tweet = tweet_generator.generate_tweet()
        assert tweet["topic"] in TOPICS_DATA.keys()

    def test_generate_tweet_username_is_valid(self, tweet_generator):
        tweet = tweet_generator.generate_tweet()
        assert tweet["username"] in USERNAMES

    def test_generate_tweet_hashtags_are_list(self, tweet_generator):
        tweet = tweet_generator.generate_tweet()
        assert isinstance(tweet["hashtags"], list)
        assert len(tweet["hashtags"]) >= 1

    def test_generate_tweet_hashtags_start_with_hash(self, tweet_generator):
        tweet = tweet_generator.generate_tweet()
        for hashtag in tweet["hashtags"]:
            assert hashtag.startswith("#")

    def test_generate_tweet_timestamp_is_iso_format(self, tweet_generator):
        tweet = tweet_generator.generate_tweet()
        # Should parse without error
        datetime.fromisoformat(tweet["timestamp"])

    def test_generate_tweet_counts_are_in_range(self, tweet_generator):
        tweet = tweet_generator.generate_tweet()
        assert 0 <= tweet["retweet_count"] <= 500
        assert 0 <= tweet["like_count"] <= 2000
        assert 100 <= tweet["followers_count"] <= 100000

    def test_generate_tweet_text_is_nonempty(self, tweet_generator):
        tweet = tweet_generator.generate_tweet()
        assert len(tweet["text"]) > 0

    def test_generate_tweet_increments_count(self, tweet_generator):
        assert tweet_generator.tweet_count == 0
        tweet_generator.generate_tweet()
        assert tweet_generator.tweet_count == 1
        tweet_generator.generate_tweet()
        assert tweet_generator.tweet_count == 2

    def test_generate_multiple_tweets_have_unique_ids(self, tweet_generator):
        tweets = [tweet_generator.generate_tweet() for _ in range(100)]
        ids = [t["id"] for t in tweets]
        assert len(ids) == len(set(ids))

    def test_generate_tweets_cover_all_topics(self, tweet_generator):
        """Over 100 tweets, all topics should appear at least once."""
        tweets = [tweet_generator.generate_tweet() for _ in range(500)]
        topics_seen = set(t["topic"] for t in tweets)
        assert topics_seen == set(TOPICS_DATA.keys())

    def test_generate_tweet_text_contains_hashtag(self, tweet_generator):
        tweet = tweet_generator.generate_tweet()
        assert "#" in tweet["text"]
