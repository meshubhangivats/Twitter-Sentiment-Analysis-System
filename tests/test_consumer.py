import pytest

from consumer.sentiment_consumer import SentimentAnalyzer
import config


class TestSentimentAnalyzer:
    def test_analyze_returns_dict(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze("This is a test tweet")
        assert isinstance(result, dict)

    def test_analyze_has_required_fields(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze("Hello world")
        required_fields = [
            "vader_compound", "vader_pos", "vader_neg", "vader_neu",
            "textblob_polarity", "textblob_subjectivity",
            "combined_score", "sentiment_label",
        ]
        for field in required_fields:
            assert field in result, f"Missing field: {field}"

    def test_analyze_positive_text(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze(
            "This is absolutely wonderful! I love it so much! Best thing ever!"
        )
        assert result["sentiment_label"] == "positive"
        assert result["combined_score"] > config.SENTIMENT_POSITIVE_THRESHOLD

    def test_analyze_negative_text(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze(
            "This is terrible and awful. Worst experience ever. I hate it."
        )
        assert result["sentiment_label"] == "negative"
        assert result["combined_score"] < config.SENTIMENT_NEGATIVE_THRESHOLD

    def test_analyze_neutral_text(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze(
            "The meeting is scheduled for 3pm on Tuesday."
        )
        assert result["sentiment_label"] == "neutral"

    def test_vader_compound_in_range(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze("Some random text here")
        assert -1.0 <= result["vader_compound"] <= 1.0

    def test_vader_proportions_sum_to_one(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze("Testing sentiment analysis")
        total = result["vader_pos"] + result["vader_neg"] + result["vader_neu"]
        assert abs(total - 1.0) < 0.01  # Allow small floating point error

    def test_textblob_polarity_in_range(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze("Another test text")
        assert -1.0 <= result["textblob_polarity"] <= 1.0

    def test_textblob_subjectivity_in_range(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze("I think this is good")
        assert 0.0 <= result["textblob_subjectivity"] <= 1.0

    def test_combined_score_is_weighted_average(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze("Great product, very happy!")
        expected = (
            config.VADER_WEIGHT * result["vader_compound"]
            + config.TEXTBLOB_WEIGHT * result["textblob_polarity"]
        )
        assert abs(result["combined_score"] - expected) < 0.0001

    def test_sentiment_label_matches_thresholds(self, sentiment_analyzer):
        """Verify label classification matches configured thresholds."""
        texts = [
            "Amazing! Incredible! Best ever!",  # Positive
            "Horrible disaster terrible failure",  # Negative
            "The item is on the table",  # Neutral
        ]
        for text in texts:
            result = sentiment_analyzer.analyze(text)
            score = result["combined_score"]
            label = result["sentiment_label"]

            if score > config.SENTIMENT_POSITIVE_THRESHOLD:
                assert label == "positive"
            elif score < config.SENTIMENT_NEGATIVE_THRESHOLD:
                assert label == "negative"
            else:
                assert label == "neutral"

    def test_analyze_empty_string(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze("")
        assert result["sentiment_label"] == "neutral"
        assert result["combined_score"] == 0.0

    def test_analyze_emoji_text(self, sentiment_analyzer):
        """VADER handles emojis well."""
        result = sentiment_analyzer.analyze("Love this! 😍🎉👏")
        assert result["vader_compound"] > 0

    def test_analyze_handles_special_characters(self, sentiment_analyzer):
        result = sentiment_analyzer.analyze("Check out @user's post: https://t.co/abc #trending")
        assert isinstance(result["combined_score"], float)

    def test_weights_sum_to_one(self, sentiment_analyzer):
        total = sentiment_analyzer.vader_weight + sentiment_analyzer.textblob_weight
        assert abs(total - 1.0) < 0.0001
