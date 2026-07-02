import csv
import json
import random
import signal
import sys
import time
import uuid
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError

try:
    from datetime import UTC
except ImportError:
    from datetime import timedelta, timezone

    UTC = timezone(timedelta(0))

sys.path.insert(0, ".")
import config
from utils.logger import get_logger

logger = get_logger("tweet-producer")

TOPICS_DATA = {
    "tech": {
        "positive": [
            "Just upgraded to the new {product} and it's absolutely incredible! {hashtag}",
            "This new AI tool is saving me hours every day. Productivity through the roof! {hashtag}",
            "Love how {product} keeps getting better with each update. Great engineering! {hashtag}",
            "Finally switched to {product} and I can't believe I waited so long. Game changer! {hashtag}",
            "The developer experience with {product} is outstanding. So well designed! {hashtag}",
        ],
        "negative": [
            "Another day, another {product} outage. This is getting ridiculous. {hashtag}",
            "Spent 3 hours debugging {product} issues. Worst developer experience ever. {hashtag}",
            "{product} just pushed a terrible update. Everything is broken now. {hashtag}",
            "Can't believe they're charging this much for {product}. Not worth it at all. {hashtag}",
            "Security breach at {product} again? Time to find alternatives. {hashtag}",
        ],
        "neutral": [
            "Just read about the new {product} release. Interesting approach to the problem. {hashtag}",
            "Comparing {product} features for our next project. Need to evaluate more. {hashtag}",
            "TIL {product} has this feature. Didn't know that existed. {hashtag}",
            "Reading the docs for {product}. Pretty standard implementation. {hashtag}",
            "New version of {product} is out. Going to test it this week. {hashtag}",
        ],
        "products": ["Python 3.13", "React 19", "GPT-5", "Kubernetes", "Rust", "Docker", "VS Code", "GitHub Copilot"],
        "hashtags": ["#tech", "#coding", "#programming", "#AI", "#devlife", "#software", "#opensource"],
    },
    "sports": {
        "positive": [
            "What an incredible game! {team} absolutely dominated tonight! {hashtag}",
            "{team} with the comeback of the century! Never doubted them for a second! {hashtag}",
            "That goal was pure magic! {team} playing at another level right now! {hashtag}",
            "Championship bound! {team} is unstoppable this season! {hashtag}",
            "Best performance I've seen from {team} in years. What a squad! {hashtag}",
        ],
        "negative": [
            "Terrible performance from {team} tonight. Absolutely embarrassing. {hashtag}",
            "Another loss for {team}. This season is a complete disaster. {hashtag}",
            "{team} defense was nonexistent today. Fire the coach already. {hashtag}",
            "Paid good money to watch {team} play like that? Never again. {hashtag}",
            "How does {team} keep making the same mistakes? Zero improvement. {hashtag}",
        ],
        "neutral": [
            "{team} plays tomorrow. Should be an interesting matchup. {hashtag}",
            "Looking at the {team} stats this season. Average performance so far. {hashtag}",
            "Trade rumors around {team}. Let's see what happens. {hashtag}",
            "{team} vs the opposition should be a close game. Hard to call it. {hashtag}",
            "Halftime score is tied. {team} needs to step up in the second half. {hashtag}",
        ],
        "teams": ["Lakers", "Warriors", "Arsenal", "Real Madrid", "Patriots", "Yankees", "Man City", "Chiefs"],
        "hashtags": ["#sports", "#gameday", "#ESPN", "#NBA", "#NFL", "#soccer", "#football"],
    },
    "politics": {
        "positive": [
            "Great to see bipartisan support for the new {policy}. Progress is possible! {hashtag}",
            "This new {policy} will help millions of families. About time! {hashtag}",
            "Impressed by the leadership shown on {policy}. This is how democracy works. {hashtag}",
            "The {policy} passing is a win for everyone. Glad to see common sense prevail. {hashtag}",
            "Finally some real action on {policy}. This gives me hope for the future. {hashtag}",
        ],
        "negative": [
            "The new {policy} is a disaster waiting to happen. Who approved this? {hashtag}",
            "Can't believe they're pushing {policy} through without proper debate. {hashtag}",
            "This {policy} will hurt working families the most. Completely out of touch. {hashtag}",
            "Another broken promise on {policy}. Same old politics, different day. {hashtag}",
            "The handling of {policy} shows exactly what's wrong with our system. {hashtag}",
        ],
        "neutral": [
            "New {policy} being debated today. Both sides have valid points. {hashtag}",
            "Reading through the {policy} proposal. It's a complex issue. {hashtag}",
            "The vote on {policy} is scheduled for next week. Waiting to see the details. {hashtag}",
            "Experts are divided on the impact of {policy}. Need more analysis. {hashtag}",
            "{policy} discussion continues. No clear consensus yet. {hashtag}",
        ],
        "policies": [
            "infrastructure bill",
            "climate policy",
            "tax reform",
            "healthcare plan",
            "education funding",
            "immigration reform",
            "trade agreement",
            "housing bill",
        ],
        "hashtags": ["#politics", "#policy", "#government", "#democracy", "#vote", "#congress"],
    },
    "entertainment": {
        "positive": [
            "Just watched {show} and wow, best episode of the season! {hashtag}",
            "{show} absolutely killed it! The writing is phenomenal this season. {hashtag}",
            "Can't stop thinking about {show}. What a masterpiece! {hashtag}",
            "If you haven't seen {show} yet, you're missing out big time! {hashtag}",
            "{show} finale was everything I hoped for and more! Perfect ending! {hashtag}",
        ],
        "negative": [
            "{show} really jumped the shark this episode. So disappointing. {hashtag}",
            "Wasted 2 hours on {show}. Worst writing I've seen in ages. {hashtag}",
            "They completely ruined {show} with that plot twist. Makes no sense. {hashtag}",
            "How did {show} get renewed? It's been terrible since season 2. {hashtag}",
            "The new {show} is just a cash grab. No originality whatsoever. {hashtag}",
        ],
        "neutral": [
            "New episode of {show} tonight. Hoping it picks up the pace. {hashtag}",
            "Watched the {show} trailer. Looks like a different direction this season. {hashtag}",
            "Anyone else watching {show}? Curious what others think. {hashtag}",
            "{show} has some good moments but it's not for everyone. {hashtag}",
            "Halfway through {show}. It's okay so far, nothing groundbreaking. {hashtag}",
        ],
        "shows": [
            "The Last of Us",
            "House of the Dragon",
            "Severance",
            "The Bear",
            "Shogun",
            "Fallout",
            "3 Body Problem",
            "True Detective",
        ],
        "hashtags": ["#entertainment", "#TV", "#streaming", "#Netflix", "#HBO", "#binge", "#mustwatch"],
    },
    "weather": {
        "positive": [
            "Beautiful sunny day today! Perfect weather for a walk in the park. {hashtag}",
            "This weather is absolutely gorgeous! Best day of the year so far. {hashtag}",
            "Finally spring is here! Loving these warm temperatures. {hashtag}",
            "Clear skies and a cool breeze. Doesn't get better than this! {hashtag}",
            "Perfect weather for outdoor activities today. Everyone get outside! {hashtag}",
        ],
        "negative": [
            "This storm is absolutely terrifying. Stay safe everyone. {hashtag}",
            "Third day of rain and flooding in the area. This is awful. {hashtag}",
            "Heat wave making it impossible to do anything. Miserable out there. {hashtag}",
            "Power outage from the storm. Still waiting for it to come back. {hashtag}",
            "Snow again? I'm so done with this winter. Enough already. {hashtag}",
        ],
        "neutral": [
            "Cloudy today with a chance of rain later. Bringing an umbrella just in case. {hashtag}",
            "Temperature should be around 70 today. Typical for this time of year. {hashtag}",
            "Weather forecast says mixed conditions this week. Planning accordingly. {hashtag}",
            "Mild day today. Nothing special weather-wise. {hashtag}",
            "Looks like the weather will be average this weekend. Good enough for errands. {hashtag}",
        ],
        "hashtags": ["#weather", "#forecast", "#nature", "#outdoors", "#climate", "#storm"],
    },
}

USERNAMES = [
    "techie_mike",
    "sarah_codes",
    "data_ninja42",
    "cloud_surfer",
    "alex_tweets",
    "jane_analyzes",
    "sports_fan99",
    "news_watcher",
    "dev_guru",
    "pixel_queen",
    "byte_master",
    "logic_lover",
    "stream_king",
    "ai_enthusiast",
    "code_warrior",
    "digital_nomad",
    "quantum_leap",
    "meta_thinker",
    "cyber_sage",
    "net_explorer",
]

TEXT_COLUMN_CANDIDATES = ("text", "tweet", "content", "full_text")
TOPIC_COLUMN_CANDIDATES = ("topic", "category", "keyword", "entity")
USERNAME_COLUMN_CANDIDATES = ("username", "user", "screen_name", "author")
TIMESTAMP_COLUMN_CANDIDATES = ("timestamp", "created_at", "date", "tweet_created")


def _first_matching_column(fieldnames: Iterable[str] | None, candidates: Iterable[str]) -> str | None:
    normalized = {field.lower().strip(): field for field in fieldnames or []}
    for candidate in candidates:
        if candidate in normalized:
            return normalized[candidate]
    return None


def _parse_count(value: object, default: int = 0) -> int:
    try:
        return max(0, int(float(value)))
    except (TypeError, ValueError):
        return default


class TweetGenerator:
    def __init__(self):
        self.tweet_count = 0

    def generate_tweet(self) -> dict:
        topic = random.choice(list(TOPICS_DATA.keys()))
        topic_data = TOPICS_DATA[topic]

        sentiment_type = random.choices(
            ["positive", "negative", "neutral"],
            weights=[0.35, 0.30, 0.35],
            k=1,
        )[0]

        template = random.choice(topic_data[sentiment_type])
        hashtag = random.choice(topic_data["hashtags"])

        if topic == "tech":
            text = template.format(product=random.choice(topic_data["products"]), hashtag=hashtag)
        elif topic == "sports":
            text = template.format(team=random.choice(topic_data["teams"]), hashtag=hashtag)
        elif topic == "politics":
            text = template.format(policy=random.choice(topic_data["policies"]), hashtag=hashtag)
        elif topic == "entertainment":
            text = template.format(show=random.choice(topic_data["shows"]), hashtag=hashtag)
        else:
            text = template.format(hashtag=hashtag)

        extra_hashtags = random.sample(topic_data["hashtags"], k=random.randint(0, 2))
        if extra_hashtags:
            text += " " + " ".join(extra_hashtags)

        self.tweet_count += 1

        return {
            "id": str(uuid.uuid4()),
            "text": text,
            "username": random.choice(USERNAMES),
            "topic": topic,
            "hashtags": [hashtag] + extra_hashtags,
            "timestamp": datetime.now(UTC).isoformat(),
            "retweet_count": random.randint(0, 500),
            "like_count": random.randint(0, 2000),
            "followers_count": random.randint(100, 100000),
        }


class CsvTweetGenerator:
    def __init__(self, source_csv: str):
        self.source_path = Path(source_csv)
        self.rows = self._load_rows(self.source_path)
        self.tweet_count = 0

    def _load_rows(self, source_path: Path) -> list[dict[str, object]]:
        with source_path.open(newline="", encoding="utf-8-sig") as csv_file:
            reader = csv.DictReader(csv_file)
            text_column = _first_matching_column(reader.fieldnames, TEXT_COLUMN_CANDIDATES)
            if text_column is None:
                expected = ", ".join(TEXT_COLUMN_CANDIDATES)
                raise ValueError(f"CSV must include one of these text columns: {expected}")

            topic_column = _first_matching_column(reader.fieldnames, TOPIC_COLUMN_CANDIDATES)
            username_column = _first_matching_column(reader.fieldnames, USERNAME_COLUMN_CANDIDATES)
            timestamp_column = _first_matching_column(reader.fieldnames, TIMESTAMP_COLUMN_CANDIDATES)
            rows = []

            for row in reader:
                text = (row.get(text_column) or "").strip()
                if not text:
                    continue

                topic = (row.get(topic_column) or "csv").strip() if topic_column else "csv"
                username = (row.get(username_column) or "csv_user").strip() if username_column else "csv_user"
                timestamp = (row.get(timestamp_column) or "").strip() if timestamp_column else ""
                hashtags = [part for part in text.split() if part.startswith("#")]

                rows.append(
                    {
                        "text": text,
                        "username": username or "csv_user",
                        "topic": topic or "csv",
                        "hashtags": hashtags,
                        "timestamp": timestamp,
                        "retweet_count": _parse_count(row.get("retweet_count")),
                        "like_count": _parse_count(row.get("like_count")),
                        "followers_count": _parse_count(row.get("followers_count"), default=100),
                    }
                )

        if not rows:
            raise ValueError("CSV source has no usable tweet text rows")
        return rows

    def generate_tweet(self) -> dict:
        row = random.choice(self.rows)
        self.tweet_count += 1
        return {
            "id": str(uuid.uuid4()),
            "text": row["text"],
            "username": row["username"],
            "topic": row["topic"],
            "hashtags": row["hashtags"],
            "timestamp": row["timestamp"] or datetime.now(UTC).isoformat(),
            "retweet_count": row["retweet_count"],
            "like_count": row["like_count"],
            "followers_count": row["followers_count"],
        }


class TweetProducer:
    def __init__(self):
        self.generator = (
            CsvTweetGenerator(config.PRODUCER_SOURCE_CSV) if config.PRODUCER_SOURCE_CSV else TweetGenerator()
        )
        self.running = False
        self.producer = None
        self._setup_producer()
        self._setup_signals()

    def _setup_producer(self):
        self.producer = KafkaProducer(
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            batch_size=config.PRODUCER_BATCH_SIZE,
            linger_ms=10,
            acks="all",
            retries=3,
        )
        logger.info("Kafka producer connected", extra={"server": config.KAFKA_BOOTSTRAP_SERVERS})

    def _setup_signals(self):
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, signum, frame):
        logger.info("Shutdown signal received, stopping producer...")
        self.running = False

    def _on_send_success(self, record_metadata):
        logger.debug(
            f"Tweet delivered to {record_metadata.topic}[{record_metadata.partition}] offset={record_metadata.offset}"
        )

    def _on_send_error(self, exc):
        logger.error(f"Failed to deliver tweet: {exc}")

    def run(self, rate: float = None):
        rate = rate or config.PRODUCER_RATE
        interval = 1.0 / rate
        self.running = True

        logger.info(f"Starting tweet producer at {rate} tweets/sec")
        tweets_sent = 0

        try:
            while self.running:
                tweet = self.generator.generate_tweet()

                future = self.producer.send(
                    config.KAFKA_RAW_TOPIC,
                    key=tweet["topic"],
                    value=tweet,
                )
                future.add_callback(self._on_send_success)
                future.add_errback(self._on_send_error)

                tweets_sent += 1
                if tweets_sent % 100 == 0:
                    logger.info(f"Tweets produced: {tweets_sent}")

                time.sleep(interval)

        except KafkaError as e:
            logger.error(f"Kafka error: {e}")
        finally:
            self.producer.flush()
            self.producer.close()
            logger.info(f"Producer stopped. Total tweets sent: {tweets_sent}")


if __name__ == "__main__":
    producer = TweetProducer()
    producer.run()
