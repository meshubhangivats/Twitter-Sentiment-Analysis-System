import os
import sqlite3
import threading
from collections import Counter
from datetime import datetime, timezone, timedelta

import sys

sys.path.insert(0, ".")
import config
from utils.logger import get_logger

logger = get_logger("storage")


class TweetDatabase:
    _local = threading.local()

    def __init__(self, db_path: str = None):
        self.db_path = db_path or config.SQLITE_DB_PATH
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
        self._init_db()

    def _get_connection(self) -> sqlite3.Connection:
        if not hasattr(self._local, "conn") or self._local.conn is None:
            self._local.conn = sqlite3.connect(self.db_path, check_same_thread=False)
            self._local.conn.execute("PRAGMA journal_mode=WAL")
            self._local.conn.execute("PRAGMA synchronous=NORMAL")
            self._local.conn.row_factory = sqlite3.Row
        return self._local.conn

    def _init_db(self):
        conn = self._get_connection()
        conn.execute("""
            CREATE TABLE IF NOT EXISTS tweets (
                id TEXT PRIMARY KEY,
                text TEXT NOT NULL,
                username TEXT NOT NULL,
                topic TEXT NOT NULL,
                hashtags TEXT,
                tweet_timestamp TEXT NOT NULL,
                retweet_count INTEGER DEFAULT 0,
                like_count INTEGER DEFAULT 0,
                vader_compound REAL,
                vader_pos REAL,
                vader_neg REAL,
                vader_neu REAL,
                textblob_polarity REAL,
                textblob_subjectivity REAL,
                combined_score REAL,
                sentiment_label TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_created_at ON tweets(created_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_sentiment ON tweets(sentiment_label)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_topic ON tweets(topic)")
        conn.commit()
        logger.info(f"Database initialized at {self.db_path}")

    def insert_tweet(self, tweet: dict):
        conn = self._get_connection()
        conn.execute("""
            INSERT OR IGNORE INTO tweets (
                id, text, username, topic, hashtags, tweet_timestamp,
                retweet_count, like_count, vader_compound, vader_pos,
                vader_neg, vader_neu, textblob_polarity, textblob_subjectivity,
                combined_score, sentiment_label, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            tweet["id"],
            tweet["text"],
            tweet["username"],
            tweet["topic"],
            ",".join(tweet.get("hashtags", [])),
            tweet.get("tweet_timestamp", ""),
            tweet.get("retweet_count", 0),
            tweet.get("like_count", 0),
            tweet.get("vader_compound"),
            tweet.get("vader_pos"),
            tweet.get("vader_neg"),
            tweet.get("vader_neu"),
            tweet.get("textblob_polarity"),
            tweet.get("textblob_subjectivity"),
            tweet.get("combined_score"),
            tweet.get("sentiment_label"),
            datetime.now(timezone.utc).isoformat(),
        ))
        conn.commit()

    def insert_tweets_batch(self, tweets: list):
        conn = self._get_connection()
        conn.executemany("""
            INSERT OR IGNORE INTO tweets (
                id, text, username, topic, hashtags, tweet_timestamp,
                retweet_count, like_count, vader_compound, vader_pos,
                vader_neg, vader_neu, textblob_polarity, textblob_subjectivity,
                combined_score, sentiment_label, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, [(
            t["id"], t["text"], t["username"], t["topic"],
            ",".join(t.get("hashtags", [])), t.get("tweet_timestamp", ""),
            t.get("retweet_count", 0), t.get("like_count", 0),
            t.get("vader_compound"), t.get("vader_pos"),
            t.get("vader_neg"), t.get("vader_neu"),
            t.get("textblob_polarity"), t.get("textblob_subjectivity"),
            t.get("combined_score"), t.get("sentiment_label"),
            datetime.now(timezone.utc).isoformat(),
        ) for t in tweets])
        conn.commit()

    def get_recent_tweets(self, limit: int = 50) -> list:
        conn = self._get_connection()
        cursor = conn.execute(
            "SELECT * FROM tweets ORDER BY created_at DESC LIMIT ?", (limit,)
        )
        return [dict(row) for row in cursor.fetchall()]

    def get_sentiment_distribution(self, minutes: int = 30) -> dict:
        conn = self._get_connection()
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
        cursor = conn.execute("""
            SELECT sentiment_label, COUNT(*) as count
            FROM tweets
            WHERE created_at > ?
            GROUP BY sentiment_label
        """, (cutoff,))
        return {row["sentiment_label"]: row["count"] for row in cursor.fetchall()}

    def get_sentiment_over_time(self, minutes: int = 30, interval_seconds: int = 60) -> list:
        conn = self._get_connection()
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
        cursor = conn.execute("""
            SELECT
                strftime('%Y-%m-%d %H:%M', created_at, 'start of minute') as time_bucket,
                sentiment_label,
                COUNT(*) as count,
                AVG(combined_score) as avg_score
            FROM tweets
            WHERE created_at > ?
            GROUP BY time_bucket, sentiment_label
            ORDER BY time_bucket
        """, (cutoff,))
        return [dict(row) for row in cursor.fetchall()]

    def get_throughput_stats(self, minutes: int = 30) -> list:
        conn = self._get_connection()
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
        cursor = conn.execute("""
            SELECT
                strftime('%Y-%m-%d %H:%M', created_at, 'start of minute') as time_bucket,
                COUNT(*) as count
            FROM tweets
            WHERE created_at > ?
            GROUP BY time_bucket
            ORDER BY time_bucket
        """, (cutoff,))
        return [dict(row) for row in cursor.fetchall()]

    def get_top_terms(self, minutes: int = 30, n: int = 15) -> list:
        conn = self._get_connection()
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
        cursor = conn.execute(
            "SELECT hashtags FROM tweets WHERE created_at > ?", (cutoff,)
        )
        counter = Counter()
        for row in cursor.fetchall():
            if row["hashtags"]:
                for tag in row["hashtags"].split(","):
                    tag = tag.strip()
                    if tag:
                        counter[tag] += 1
        return counter.most_common(n)

    def get_total_count(self) -> int:
        conn = self._get_connection()
        cursor = conn.execute("SELECT COUNT(*) as cnt FROM tweets")
        return cursor.fetchone()["cnt"]

    def get_topic_distribution(self, minutes: int = 30) -> dict:
        conn = self._get_connection()
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
        cursor = conn.execute("""
            SELECT topic, COUNT(*) as count
            FROM tweets
            WHERE created_at > ?
            GROUP BY topic
        """, (cutoff,))
        return {row["topic"]: row["count"] for row in cursor.fetchall()}

    def close(self):
        if hasattr(self._local, "conn") and self._local.conn:
            self._local.conn.close()
            self._local.conn = None
