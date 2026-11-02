"""Odczyt tematow alerts, anomalies, weather.current i przygotowanie tabel dla dashboardu (osoba D).

Dwa zrodla:
- pliki: katalog z alerts.jsonl, anomalies.jsonl, weather.current.jsonl (demo albo zrzut z tematow),
- kafka: ostatnie wiadomosci z kazdej partycji tematu (bez grupy konsumentow, nic nie zatwierdza).
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
_AIRPORTS = json.loads((ROOT / "contracts" / "airports.json").read_text())
AIRPORTS = [a["iata"] for a in _AIRPORTS]
AIRPORT_POS = {a["iata"]: (a["lat"], a["lon"]) for a in _AIRPORTS}
TOPICS = ("alerts", "anomalies", "weather.current", "opensky.states")
LEVELS = ("low", "medium", "high")
# alert to wynik okna 15 min liczony co 30 s, ts = czas wyslania, nie poczatek okna
WINDOW = 900
STALE_AFTER = 1800

ALERT_COLS = ["ts", "airport", "risk", "level", "reason", "aircraft", "delay_prob"]
ANOMALY_COLS = ["ts", "airport", "type", "icao24", "detail"]
WEATHER_COLS = ["ts", "airport", "temperature_2m", "wind_speed_10m", "wind_gusts_10m",
                "precipitation", "cloud_cover"]
STATE_COLS = ["ts", "airport", "icao24", "callsign", "lat", "lon", "baro_altitude", "velocity",
              "true_track", "vertical_rate", "on_ground"]
COLS = {"alerts": ALERT_COLS, "anomalies": ANOMALY_COLS, "weather.current": WEATHER_COLS,
        "opensky.states": STATE_COLS}
# pozycje samolotow: ostatni stan kazdego samolotu z ostatnich POSITION_AGE sekund (producent co 120 s)
POSITION_AGE = 300


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(row, dict):
            rows.append(row)
    return rows


class FileSource:
    def __init__(self, folder: str | Path):
        self.folder = Path(folder)

    def label(self) -> str:
        return f"pliki: {self.folder}"

    def rows(self, topic: str) -> list[dict]:
        return read_jsonl(self.folder / f"{topic}.jsonl")


class KafkaSource:
    """czyta ostatnie `limit` wiadomosci z kazdej partycji tematu <prefix><topic>"""

    def __init__(self, bootstrap: str, prefix: str = "", limit: int = 2000, timeout: float = 5.0):
        self.bootstrap, self.prefix, self.limit, self.timeout = bootstrap, prefix, limit, timeout

    def label(self) -> str:
        return f"kafka: {self.bootstrap}, tematy {self.prefix or '(produkcyjne)'}"

    def topic(self, topic: str) -> str:
        return f"{self.prefix}{topic}"

    def rows(self, topic: str) -> list[dict]:
        from confluent_kafka import Consumer, TopicPartition

        name = self.topic(topic)
        c = Consumer({"bootstrap.servers": self.bootstrap, "group.id": "dev-d-dashboard",
                      "enable.auto.commit": False, "auto.offset.reset": "earliest"})
        try:
            meta = c.list_topics(name, timeout=self.timeout)
            parts = meta.topics.get(name)
            if parts is None or parts.error is not None:
                return []
            assign, ends = [], {}
            for p in parts.partitions:
                lo, hi = c.get_watermark_offsets(TopicPartition(name, p), timeout=self.timeout)
                if hi > lo:
                    assign.append(TopicPartition(name, p, max(lo, hi - self.limit)))
                    ends[p] = hi
            if not assign:
                return []
            c.assign(assign)
            rows, done = [], set()
            idle = 0
            while len(done) < len(ends) and idle < 3:
                msgs = c.consume(500, timeout=1.0)
                if not msgs:
                    idle += 1
                    continue
                idle = 0
                for m in msgs:
                    if m.error():
                        continue
                    try:
                        row = json.loads(m.value())
                    except (TypeError, ValueError):
                        continue
                    if isinstance(row, dict):
                        rows.append(row)
                    if m.offset() + 1 >= ends[m.partition()]:
                        done.add(m.partition())
            return rows
        finally:
            c.close()


def source_from_env() -> FileSource | KafkaSource:
    boot = os.environ.get("KAFKA_BOOTSTRAP", "").strip()
    if boot:
        return KafkaSource(boot, os.environ.get("TOPIC_PREFIX", ""))
    return FileSource(os.environ.get("DASHBOARD_DATA", ROOT / "out" / "demo"))


def frame(rows: list[dict], topic: str) -> pd.DataFrame:
    cols = COLS[topic]
    df = pd.DataFrame(rows)
    for c in cols:
        if c not in df.columns:
            df[c] = None
    if df.empty:
        return df[cols]
    df = df[df["airport"].isin(AIRPORTS)].copy()
    df["ts"] = pd.to_numeric(df["ts"], errors="coerce")
    df = df.dropna(subset=["ts"])
    df["ts"] = df["ts"].astype("int64")
    df["time"] = pd.to_datetime(df["ts"], unit="s", utc=True)
    if topic == "opensky.states":
        for c in ("lat", "lon", "baro_altitude", "velocity", "true_track", "vertical_rate"):
            df[c] = pd.to_numeric(df[c], errors="coerce")
        df = df.dropna(subset=["lat", "lon"])
        df["on_ground"] = df["on_ground"].fillna(False).astype(bool)
    if topic == "alerts":
        df["risk"] = pd.to_numeric(df["risk"], errors="coerce")
        df["delay_prob"] = pd.to_numeric(df["delay_prob"], errors="coerce")
        df["aircraft"] = pd.to_numeric(df["aircraft"], errors="coerce")
        df["level"] = df["level"].astype(object).where(df["level"].isin(LEVELS), None)
    return df.sort_values("ts").reset_index(drop=True)


def dedupe_alerts(alerts: pd.DataFrame) -> pd.DataFrame:
    """jedno okno 15 min daje kilka alertow (aktualizacje co 30 s): zostaje ostatni z kazdego przedzialu"""
    if alerts.empty:
        return alerts
    a = alerts.copy()
    a["bucket"] = a["ts"] // WINDOW
    a = a.drop_duplicates(subset=["airport", "bucket"], keep="last")
    return a.drop(columns="bucket").reset_index(drop=True)


def latest(df: pd.DataFrame) -> dict[str, dict]:
    if df.empty:
        return {}
    last = df.sort_values("ts").groupby("airport").tail(1)
    return {r["airport"]: r for r in last.to_dict("records")}


def since(df: pd.DataFrame, now: int, hours: float) -> pd.DataFrame:
    if df.empty:
        return df
    return df[df["ts"] >= now - int(hours * 3600)]


def positions(states: pd.DataFrame, now: int) -> pd.DataFrame:
    """ostatnia znana pozycja kazdego samolotu, tylko swieze (stare znikaja z mapy)"""
    if states.empty:
        return states
    fresh = states[states["ts"] >= now - POSITION_AGE]
    return fresh.sort_values("ts").drop_duplicates(subset=["airport", "icao24"], keep="last").reset_index(drop=True)


def anomaly_counts(anomalies: pd.DataFrame) -> pd.DataFrame:
    if anomalies.empty:
        return pd.DataFrame(columns=["airport", "type", "count"])
    return anomalies.groupby(["airport", "type"]).size().reset_index(name="count")


def age_text(ts: int | None, now: int) -> str:
    if ts is None:
        return "brak danych"
    s = max(0, now - int(ts))
    if s < 90:
        return f"{s} s temu"
    if s < 5400:
        return f"{s // 60} min temu"
    return f"{s // 3600} h temu"


def is_stale(ts: int | None, now: int) -> bool:
    return ts is None or now - int(ts) > STALE_AFTER


def load(source, now: int | None, hours: float) -> dict:
    """now=None: teraz = najnowsza wiadomosc (zrzuty i demo)"""
    out = {t: frame(source.rows(t), t) for t in TOPICS}
    if now is None:
        ts = [int(out[t]["ts"].max()) for t in TOPICS if not out[t].empty]
        now = max(ts) if ts else int(time.time())
    out["now"] = now
    out["alerts_window"] = since(dedupe_alerts(out["alerts"]), now, hours)
    out["anomalies_window"] = since(out["anomalies"], now, hours)
    out["weather_window"] = since(out["weather.current"], now, hours)
    out["positions"] = positions(out["opensky.states"], now)
    return out
