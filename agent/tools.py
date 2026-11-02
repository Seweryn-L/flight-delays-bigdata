"""Odczyt tematów alerts, anomalies i weather.current. Nic nie zapisuje."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "data" / "fixtures"
AIRPORTS = ("ATL", "ORD", "DFW", "JFK", "LAX")
CACHE_SECONDS = 15
# zegar odniesienia dla okna anomalii; dashboard ustawia go na swoje "teraz"
CLOCK = None
_cache: dict[str, tuple[float, list[dict]]] = {}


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


def _prefix() -> str:
    # np. dev-c- do testow, pusty = tematy produkcyjne
    return os.environ.get("TOPIC_PREFIX", "").strip()


def _rows_from_kafka(topic: str, limit: int = 400) -> list[dict]:
    try:
        import confluent_kafka  # noqa: F401
    except ImportError:
        return _rows_from_kafka_python(_prefix() + topic, limit)
    return _rows_from_confluent(_prefix() + topic, limit)


def _rows_from_confluent(topic: str, limit: int) -> list[dict]:
    # confluent-kafka dziala z pythonem 3.12 na n1, kafka-python 2.0.2 nie
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": _bootstrap(),
                         "group.id": os.environ.get("KAFKA_GROUP_ID", "dev-b-agent"),
                         "enable.auto.commit": False})
    try:
        meta = consumer.list_topics(topic, timeout=5)
        info = meta.topics.get(topic)
        if info is None or info.error is not None:
            return []
        assigned, ends = [], {}
        for number in sorted(info.partitions):
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, number), timeout=5)
            if high > low:
                assigned.append(TopicPartition(topic, number, max(low, high - limit)))
                ends[number] = high
        if not assigned:
            return []
        consumer.assign(assigned)
        rows, done, idle = [], set(), 0
        while len(done) < len(ends) and idle < 3:
            messages = consumer.consume(500, timeout=1.0)
            if not messages:
                idle += 1
                continue
            idle = 0
            for message in messages:
                if message.error():
                    continue
                try:
                    value = json.loads(message.value())
                except (TypeError, ValueError):
                    value = None
                if isinstance(value, dict):
                    rows.append(value)
                if message.offset() + 1 >= ends[message.partition()]:
                    done.add(message.partition())
        return rows
    finally:
        consumer.close()


def _rows_from_kafka_python(topic: str, limit: int = 400) -> list[dict]:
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
    # jedno pytanie woła get_* dla 5 lotnisk, wiec temat czytamy raz na CACHE_SECONDS
    key = f"{_bootstrap()}|{_prefix()}|{topic}"
    hit = _cache.get(key)
    if hit and time.monotonic() - hit[0] < CACHE_SECONDS:
        return hit[1]
    rows = _rows_from_kafka(topic) if _bootstrap() else _rows_from_jsonl(topic)
    _cache[key] = (time.monotonic(), rows)
    return rows


def now(rows: list[dict] | None = None) -> int:
    """teraz: zegar dashboardu, zegar systemu przy kafce, a przy plikach najnowsza wiadomosc"""
    if CLOCK is not None:
        return int(CLOCK())
    if _bootstrap() or not rows:
        return int(time.time())
    return max(int(row.get("ts") or 0) for row in rows)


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
    # okno liczone od "teraz", nie od najnowszej anomalii: wczorajsze nie moga udawac swiezych
    cutoff = now(rows) - int(minutes) * 60
    return [row for row in rows if int(row.get("ts") or 0) >= cutoff]
