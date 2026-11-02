"""Odczyt tematów alerts, anomalies i weather.current. Nic nie zapisuje."""

from __future__ import annotations

import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "data" / "fixtures"
AIRPORTS = ("ATL", "ORD", "DFW", "JFK", "LAX")


def _bootstrap() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "").strip()


def _rows_from_jsonl(topic: str) -> list[dict]:
    path = FIXTURES / f"{topic}.jsonl"
    if not path.exists():
        return []
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def _rows_from_kafka(topic: str, limit: int = 400) -> list[dict]:
    from kafka import KafkaConsumer, TopicPartition

    servers = [item.strip() for item in _bootstrap().split(",") if item.strip()]
    consumer = KafkaConsumer(
        bootstrap_servers=servers,
        group_id=None,
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    )
    try:
        partitions = consumer.partitions_for_topic(topic) or set()
        if not partitions:
            return []
        assigned = [TopicPartition(topic, number) for number in sorted(partitions)]
        consumer.assign(assigned)
        ends = consumer.end_offsets(assigned)
        for partition in assigned:
            end = ends[partition]
            consumer.seek(partition, max(0, end - limit))
        rows = []
        for message in consumer:
            if isinstance(message.value, dict):
                rows.append(message.value)
            if len(rows) >= limit * max(1, len(assigned)):
                break
        return rows
    finally:
        consumer.close()


def _rows(topic: str) -> list[dict]:
    if _bootstrap():
        return _rows_from_kafka(topic)
    return _rows_from_jsonl(topic)


def _latest(rows: list[dict]) -> dict | None:
    if not rows:
        return None
    return max(rows, key=lambda row: int(row.get("ts") or 0))


def get_risk(airport: str) -> dict | None:
    rows = [row for row in _rows("alerts") if row.get("airport") == airport]
    return _latest(rows)


def get_weather(airport: str) -> dict | None:
    rows = [row for row in _rows("weather.current") if row.get("airport") == airport]
    return _latest(rows)


def get_anomalies(airport: str, minutes: int) -> list[dict]:
    rows = [row for row in _rows("anomalies") if row.get("airport") == airport]
    if not rows:
        return []
    newest = max(int(row.get("ts") or 0) for row in rows)
    cutoff = newest - int(minutes) * 60
    return [row for row in rows if int(row.get("ts") or 0) >= cutoff]
