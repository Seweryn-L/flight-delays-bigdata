"""Sztuczne dane do pokazania dashboardu bez klastra: python dashboard/demo.py [katalog]

Scenariusz z ostatnich 6 godzin: nad ORD przechodzi burza (porywy, opady, krazenia, drugi krag,
spadek odlotow), w JFK pada, DFW sie uspokaja, ATL i LAX spokojnie. Ryzyko liczone tym samym wzorem
co strumien A (streaming/risk.py), wiec liczby sa spojne z pogoda. Dane sa zmyslone, nie sa wynikiem systemu.
"""
from __future__ import annotations

import json
import math
import random
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HOURS = 6


def risk_of(g, p, c):
    parts = {"porywy wiatru": 0.5 * min(g / 60, 1), "opady": 0.3 * min(p / 5, 1),
             "zachmurzenie": 0.2 * min(c / 100, 1)}
    risk = round(sum(parts.values()), 3)
    level = "high" if risk >= 0.66 else "medium" if risk >= 0.33 else "low"
    reason = max(parts, key=parts.get) if risk >= 0.33 else "spokojnie"
    return risk, level, reason


def bump(t, center, width):
    # gladki "garb" w czasie, 0..1
    return math.exp(-((t - center) / width) ** 2)


def weather_at(airport, t, now, rnd):
    h = (t - now) / 3600  # od -6 do 0
    if airport == "ORD":
        s = bump(h, -0.6, 1.2)
        g, p, c = 22 + 52 * s, 4.5 * max(0, s - 0.25), 35 + 65 * s
    elif airport == "JFK":
        s = bump(h, -1.5, 2.5)
        g, p, c = 20 + 14 * s, 3.2 * s, 55 + 45 * s
    elif airport == "DFW":
        s = bump(h, -4.5, 1.5)
        g, p, c = 18 + 40 * s, 2.5 * s, 30 + 60 * s
    elif airport == "ATL":
        g, p, c = 16 + 4 * math.sin(h), 0.0, 45 + 15 * math.sin(h / 2)
    else:
        g, p, c = 12 + 3 * math.sin(h * 1.3), 0.0, 5 + 5 * math.sin(h)
    g = max(0.0, g + rnd.uniform(-2, 2))
    p = max(0.0, p + (rnd.uniform(-0.2, 0.2) if p > 0 else 0))
    c = min(100.0, max(0.0, c + rnd.uniform(-4, 4)))
    temp = {"ATL": 18, "ORD": 7, "DFW": 21, "JFK": 10, "LAX": 22}[airport] + rnd.uniform(-1, 1)
    return round(g, 1), round(p, 1), round(c), round(temp, 1)


def generate(folder: Path, now: int | None = None, seed: int = 7) -> Path:
    rnd = random.Random(seed)
    now = int(now or time.time())
    start = now - HOURS * 3600
    airports = [a["iata"] for a in json.loads((ROOT / "contracts" / "airports.json").read_text())]
    base_traffic = {"ATL": 95, "ORD": 88, "DFW": 80, "JFK": 64, "LAX": 70}
    model_from = now - 3 * 3600  # strumien v2 z delay_prob dziala od 3 h

    weather, alerts, anomalies = [], [], []
    for a in airports:
        for t in range(start, now + 1, 900):
            g, p, c, temp = weather_at(a, t, now, rnd)
            weather.append({"ts": t, "airport": a, "temperature_2m": temp,
                            "wind_speed_10m": round(g * 0.6, 1), "wind_gusts_10m": g,
                            "precipitation": p, "cloud_cover": c})
        for t in range(start + 30, now + 1, 60):
            g, p, c, _ = weather_at(a, t, now, rnd)
            risk, level, reason = risk_of(g, p, c)
            traffic = base_traffic[a] * (1 - 0.45 * risk) + rnd.randint(-4, 4)
            row = {"ts": t, "airport": a, "risk": risk, "level": level, "reason": reason,
                   "aircraft": max(0, int(traffic))}
            if t >= model_from:
                row["delay_prob"] = round(min(0.95, 0.17 + 0.3 * risk + rnd.uniform(-0.03, 0.03)), 3)
            alerts.append(row)

    def anomaly(t, a, typ, icao, detail):
        anomalies.append({"ts": t, "airport": a, "type": typ, "icao24": icao, "detail": detail})

    anomaly(now - 5400, "ORD", "holding", "a4b2c1", "1.1 okrazen w 10 min")
    anomaly(now - 4300, "ORD", "holding", "a83f20", "1.0 okrazen w 10 min")
    anomaly(now - 3700, "ORD", "go_around", "abd114", "zejscie do 210 m nad lotniskiem, potem wznoszenie 6.1 m/s")
    anomaly(now - 3100, "ORD", "holding", "a1c0e9", "1.4 okrazen w 10 min | pogoda: porywy 68 km/h, opady 3.1 mm")
    anomaly(now - 2600, "ORD", "departure_drop", None, "3 odlotow w 15 min, oczekiwane ok. 11.2 (z=-3.4) | pogoda: porywy 72 km/h, opady 3.8 mm")
    anomaly(now - 1500, "ORD", "holding", "a6612d", "0.9 okrazen w 10 min | pogoda: porywy 70 km/h, opady 3.5 mm")
    anomaly(now - 900, "ORD", "go_around", "a2f7b8", "zejscie do 180 m nad lotniskiem, potem wznoszenie 7.4 m/s | pogoda: porywy 66 km/h, opady 2.9 mm")
    anomaly(now - 7800, "JFK", "holding", "a9e004", "1.1 okrazen w 10 min")
    anomaly(now - 2000, "JFK", "go_around", "ac11f3", "zejscie do 260 m nad lotniskiem, potem wznoszenie 5.2 m/s")
    anomaly(now - 16500, "DFW", "holding", "a7701e", "0.9 okrazen w 10 min")
    anomaly(now - 15800, "DFW", "departure_drop", None, "5 odlotow w 15 min, oczekiwane ok. 13.6 (z=-2.6) | pogoda: porywy 55 km/h, opady 2.3 mm")
    anomaly(now - 11000, "ATL", "go_around", "a0f3d2", "zejscie do 240 m nad lotniskiem, potem wznoszenie 4.8 m/s")

    states = []
    centers = {a["iata"]: (a["lat"], a["lon"]) for a in json.loads((ROOT / "contracts" / "airports.json").read_text())}
    prefixes = {"ATL": "DAL", "ORD": "UAL", "DFW": "AAL", "JFK": "JBU", "LAX": "SWA"}
    for a in airports:
        lat0, lon0 = centers[a]
        fleet = []
        for i in range(base_traffic[a] // 2):
            ground = rnd.random() < 0.3
            ang, dist = rnd.uniform(0, 2 * math.pi), (rnd.uniform(0, 0.03) if ground else rnd.uniform(0.05, 0.48))
            fleet.append({"icao24": f"{a.lower()}{i:03d}", "callsign": f"{prefixes[a]}{rnd.randint(100, 2999)}",
                          "ang": ang, "dist": dist, "ground": ground, "track": rnd.uniform(0, 360)})
        if a == "ORD":   # krazacy samolot z listy anomalii i drugi krag
            fleet.append({"icao24": "a6612d", "callsign": "ENY3301", "hold": True})
            fleet.append({"icao24": "a2f7b8", "callsign": "UAL2045", "ga": True})
        for k, t in enumerate(range(now - 480, now + 1, 120)):
            for f in fleet:
                if f.get("hold"):
                    ang = k * 1.3
                    lat, lon = lat0 + 0.32 + 0.08 * math.sin(ang), lon0 - 0.25 + 0.08 * math.cos(ang)
                    alt, vr, track, ground = 1800.0, 0.0, (math.degrees(ang) + 90) % 360, False
                elif f.get("ga"):
                    lat, lon = lat0 + 0.02 * k, lon0 - 0.01 * k
                    alt, vr, track, ground = 180.0 + 250 * k, 7.4, 330.0, False
                else:
                    lat = lat0 + f["dist"] * math.sin(f["ang"])
                    lon = lon0 + f["dist"] * math.cos(f["ang"])
                    ground = f["ground"]
                    alt = None if ground else round(300 + f["dist"] * 9000 + rnd.uniform(-150, 150), 0)
                    vr = 0.0 if ground else round(rnd.uniform(-6, 6), 1)
                    track = f["track"]
                states.append({"ts": t, "airport": a, "icao24": f["icao24"], "callsign": f["callsign"],
                               "lat": round(lat, 4), "lon": round(lon, 4), "baro_altitude": alt,
                               "velocity": 8.0 if ground else round(rnd.uniform(70, 160), 1),
                               "true_track": round(track, 1), "vertical_rate": vr, "on_ground": ground})

    folder.mkdir(parents=True, exist_ok=True)
    for name, rows in (("weather.current", weather), ("alerts", alerts), ("anomalies", anomalies),
                       ("opensky.states", states)):
        rows.sort(key=lambda r: r["ts"])
        with open(folder / f"{name}.jsonl", "w", encoding="utf-8") as f:
            for r in rows:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return folder


if __name__ == "__main__":
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "out" / "demo"
    print(f"dane demo zapisane w {generate(out)}")
