from __future__ import annotations

import csv
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

TEXT_FIELDS = ("text", "tweet", "full_text", "content", "body")
ITEM_FIELDS = ("data", "tweets", "results", "items")


def load_xquik_tweets(path: str | Path) -> list[dict[str, Any]]:
    export_path = Path(path)
    rows = _read_export_rows(export_path)
    tweets = [
        _normalize_xquik_row(row, index)
        for index, row in enumerate(rows)
        if isinstance(row, dict)
    ]
    if not tweets:
        raise ValueError(f"No tweet rows found in Xquik export: {export_path}")
    return tweets


def _read_export_rows(path: Path) -> list[dict[str, Any]]:
    if path.suffix.lower() == ".csv":
        with path.open(newline="", encoding="utf-8") as csv_file:
            return list(csv.DictReader(csv_file))

    text = path.read_text(encoding="utf-8")
    try:
        payload = json.loads(text)
        return _extract_rows(payload)
    except json.JSONDecodeError:
        rows = [
            json.loads(line)
            for line in text.splitlines()
            if line.strip()
        ]
        return [row for row in rows if isinstance(row, dict)]


def _extract_rows(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        for field in ITEM_FIELDS:
            value = payload.get(field)
            if isinstance(value, list):
                return [item for item in value if isinstance(item, dict)]
        return [payload]
    return []


def _normalize_xquik_row(row: dict[str, Any], index: int) -> dict[str, Any]:
    text = _first_text(row)
    if not text:
        raise ValueError(f"Xquik export row {index + 1} is missing text")

    author = row.get("author")
    username = _string(row.get("username") or row.get("userName"))
    if not username and isinstance(author, dict):
        username = _string(author.get("username") or author.get("screen_name") or author.get("name"))

    return {
        "id": _string(row.get("id") or row.get("tweet_id") or uuid.uuid4()),
        "text": text,
        "username": username or "xquik_export",
        "topic": _string(row.get("topic") or row.get("query") or row.get("source")) or "xquik",
        "hashtags": _hashtags(row),
        "timestamp": _string(row.get("created_at") or row.get("timestamp")) or datetime.now(timezone.utc).isoformat(),
        "retweet_count": _int(row.get("retweet_count") or row.get("retweets")),
        "like_count": _int(row.get("like_count") or row.get("likes") or row.get("favorite_count")),
        "followers_count": _int(row.get("followers_count")),
    }


def _first_text(row: dict[str, Any]) -> str:
    for field in TEXT_FIELDS:
        value = _string(row.get(field))
        if value:
            return value
    return ""


def _hashtags(row: dict[str, Any]) -> list[str]:
    raw_hashtags = row.get("hashtags") or row.get("tags") or []
    if isinstance(raw_hashtags, str):
        values = [part.strip() for part in raw_hashtags.split(",")]
    elif isinstance(raw_hashtags, list):
        values = [_string(item).strip() for item in raw_hashtags]
    else:
        values = []

    tags = []
    for value in values:
        if not value:
            continue
        tags.append(value if value.startswith("#") else f"#{value}")
    return tags or ["#xquik"]


def _string(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0
