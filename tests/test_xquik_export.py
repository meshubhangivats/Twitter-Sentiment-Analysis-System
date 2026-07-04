import json
import tempfile
import unittest
from pathlib import Path

import config
from producer.xquik_export import load_xquik_tweets


class XquikExportTests(unittest.TestCase):
    def test_load_xquik_json_export(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            export_path = Path(temp_dir) / "xquik.json"
            export_path.write_text(
                json.dumps({
                    "data": [
                        {
                            "id": "tweet-1",
                            "text": "Xquik export works with Kafka",
                            "username": "analyst",
                            "hashtags": ["data"],
                            "likes": 7,
                            "retweets": 2,
                        }
                    ]
                }),
                encoding="utf-8",
            )

            tweets = load_xquik_tweets(export_path)

        self.assertEqual(
            tweets,
            [
                {
                    "id": "tweet-1",
                    "text": "Xquik export works with Kafka",
                    "username": "analyst",
                    "topic": "xquik",
                    "hashtags": ["#data"],
                    "timestamp": tweets[0]["timestamp"],
                    "retweet_count": 2,
                    "like_count": 7,
                    "followers_count": 0,
                }
            ],
        )

    def test_load_xquik_jsonl_export(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            export_path = Path(temp_dir) / "xquik.jsonl"
            export_path.write_text(
                '{"tweet":"First row","query":"launch"}\n{"full_text":"Second row","tags":"news,api"}\n',
                encoding="utf-8",
            )

            tweets = load_xquik_tweets(export_path)

        self.assertEqual([tweet["text"] for tweet in tweets], ["First row", "Second row"])
        self.assertEqual(tweets[0]["topic"], "launch")
        self.assertEqual(tweets[1]["hashtags"], ["#news", "#api"])

    def test_load_xquik_csv_export(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            export_path = Path(temp_dir) / "xquik.csv"
            export_path.write_text(
                "id,text,userName,like_count,retweet_count\n1,CSV text,reporter,3,1\n",
                encoding="utf-8",
            )

            tweets = load_xquik_tweets(export_path)

        self.assertEqual(tweets[0]["text"], "CSV text")
        self.assertEqual(tweets[0]["username"], "reporter")
        self.assertEqual(tweets[0]["like_count"], 3)
        self.assertEqual(tweets[0]["retweet_count"], 1)

    def test_xquik_export_config_defaults_are_opt_in(self):
        self.assertEqual(config.XQUIK_EXPORT_PATH, "")
        self.assertIs(config.XQUIK_EXPORT_LOOP, False)


if __name__ == "__main__":
    unittest.main()
