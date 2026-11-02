"""Producent C: OpenSky (co 120 s) + Open-Meteo (co 15 min) -> pliki JSONL albo Kafka.

Uruchomienie lokalnie:  python producers/producer.py
Po bramce 1 (n4):       SINK=kafka python producers/producer.py
Tryb testowy bez API:   python producers/producer.py --replay producers/tests_data/opensky_sample.json --once
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

for p in (Path.home() / "os-c" / ".env", Path(__file__).parent / ".env"):
    if p.exists():
        load_dotenv(p)

AIRPORTS = {
    "ATL": (33.6407, -84.4277),
    "ORD": (41.9742, -87.9073),
    "DFW": (32.8998, -97.0403),
    "JFK": (40.6413, -73.7781),
    "LAX": (33.9416, -118.4085),
}
BOX = 0.5
OPENSKY_URL = "https://opensky-network.org/api/states/all"
WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
TOKEN_URL = os.getenv(
    "OPENSKY_TOKEN_URL",
    "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token",
)
OPENSKY_EVERY = 120
WEATHER_EVERY = 900
OUT = Path(__file__).resolve().parent.parent / "out"


class Sink:
    """Zapis do plikow JSONL (domyslnie) albo na Kafke."""

    def __init__(self):
        self.mode = os.getenv("SINK", "file")
        if self.mode == "kafka":
            from confluent_kafka import Producer
            self.p = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "n1:9092")})
            self.topics = {
                "opensky": os.getenv("TOPIC_OPENSKY", "dev-c-opensky"),
                "weather": os.getenv("TOPIC_WEATHER", "dev-c-weather"),
            }
        else:
            OUT.mkdir(exist_ok=True)

    def send(self, kind, key, msg):
        if self.mode == "kafka":
            self.p.produce(self.topics[kind], key=key, value=json.dumps(msg))
            self.p.poll(0)
        else:
            with open(OUT / f"{kind}.jsonl", "a") as f:
                f.write(json.dumps(msg) + "\n")

    def flush(self):
        if self.mode == "kafka":
            self.p.flush(10)


class OpenSky:
    def __init__(self):
        self.cid = os.getenv("OPENSKY_CLIENT_ID")
        self.secret = os.getenv("OPENSKY_CLIENT_SECRET")
        if not (self.cid and self.secret):
            root = Path(__file__).resolve().parent.parent
            for f in (root / "credentials.json", Path.home() / "os-c" / "credentials.json"):
                if f.exists():
                    j = json.loads(f.read_text())
                    self.cid = j.get("clientId") or j.get("client_id")
                    self.secret = j.get("clientSecret") or j.get("client_secret")
                    break
        self.token = None
        self.exp = 0

    def headers(self):
        if not (self.cid and self.secret):
            return {}  # anonimowo - tylko do testow
        if time.time() > self.exp - 30:
            r = requests.post(TOKEN_URL, data={
                "grant_type": "client_credentials",
                "client_id": self.cid, "client_secret": self.secret}, timeout=20)
            r.raise_for_status()
            j = r.json()
            self.token = j["access_token"]
            self.exp = time.time() + j.get("expires_in", 300)
        return {"Authorization": f"Bearer {self.token}"}

    def fetch(self, lat, lon):
        params = {"lamin": lat - BOX, "lamax": lat + BOX, "lomin": lon - BOX, "lomax": lon + BOX}
        return requests.get(OPENSKY_URL, params=params, headers=self.headers(), timeout=30)


def parse_states(airport, data):
    ts = data.get("time") or int(time.time())
    out = []
    for s in data.get("states") or []:
        out.append({
            "ts": int(ts), "airport": airport, "icao24": s[0],
            "callsign": (s[1] or "").strip() or None,
            "lat": s[6], "lon": s[5], "baro_altitude": s[7],
            "velocity": s[9], "true_track": s[10], "vertical_rate": s[11],
            "on_ground": s[8],
        })
    return out


def fetch_weather(airport, lat, lon):
    r = requests.get(WEATHER_URL, params={
        "latitude": lat, "longitude": lon,
        "current": "temperature_2m,precipitation,wind_speed_10m,wind_gusts_10m,cloud_cover",
    }, timeout=20)
    r.raise_for_status()
    c = r.json()["current"]
    return {
        "ts": int(time.time()), "airport": airport,
        "temperature_2m": c["temperature_2m"], "wind_speed_10m": c["wind_speed_10m"],
        "wind_gusts_10m": c["wind_gusts_10m"], "precipitation": c["precipitation"],
        "cloud_cover": c["cloud_cover"],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--replay", help="plik JSON z zapisana odpowiedzia OpenSky (zamiast API)")
    ap.add_argument("--once", action="store_true", help="jeden cykl i koniec")
    ap.add_argument("--save-raw", action="store_true", help="zapisuj surowe odpowiedzi OpenSky do out/raw/")
    args = ap.parse_args()

    sink, osky = Sink(), OpenSky()
    interval = OPENSKY_EVERY
    next_sky = next_wx = 0.0
    while True:
        now = time.time()
        if now >= next_sky:
            ok = True
            for ap_code, (lat, lon) in AIRPORTS.items():
                try:
                    if args.replay:
                        data = json.load(open(args.replay))
                    else:
                        r = osky.fetch(lat, lon)
                        if r.status_code == 429:
                            interval = min(interval * 2, 3600)
                            print(f"429 -> odstep {interval}s", file=sys.stderr)
                            ok = False
                            break
                        r.raise_for_status()
                        data = r.json()
                        if args.save_raw:
                            d = OUT / "raw"; d.mkdir(parents=True, exist_ok=True)
                            (d / f"{ap_code}_{int(now)}.json").write_text(json.dumps(data))
                    rows = parse_states(ap_code, data)
                    for m in rows:
                        sink.send("opensky", m["icao24"], m)
                    print(f"{ap_code}: {len(rows)} samolotow")
                except Exception as e:  # blad sieci -> pomijamy lotnisko/cykl
                    print(f"blad OpenSky {ap_code}: {e}", file=sys.stderr)
            if ok and interval > OPENSKY_EVERY and not args.replay:
                interval = max(OPENSKY_EVERY, interval // 2)  # powrot do normalnego odstepu
            next_sky = time.time() + interval
        if now >= next_wx and not args.replay:
            for ap_code, (lat, lon) in AIRPORTS.items():
                try:
                    m = fetch_weather(ap_code, lat, lon)
                    sink.send("weather", ap_code, m)
                    print(f"{ap_code}: pogoda ok")
                except Exception as e:
                    print(f"blad pogody {ap_code}: {e}", file=sys.stderr)
            next_wx = time.time() + WEATHER_EVERY
        sink.flush()
        if args.once:
            break
        time.sleep(max(1, min(next_sky, next_wx if not args.replay else next_sky) - time.time()))


if __name__ == "__main__":
    main()
