"""Konfiguracja Dremio przez REST API: konto admina, zrodlo HDFS, spaces bronze/silver/gold, widoki.

Uruchamiane przez infra/dremio.sh setup (stdlib, bez zewnetrznych pakietow). Mozna uruchamiac wielokrotnie.

Zmienne srodowiska:
  DREMIO_URL       domyslnie http://localhost:9047
  DREMIO_USER      domyslnie admin
  DREMIO_PASSWORD  wymagane (nie trafia do repo)
  HDFS_HOST/PORT   domyslnie n1 / 9000

Model: pliki w HDFS to zrodlo "lake" (dane fizyczne); spaces bronze/silver/gold zawieraja widoki (VDS)
nad nimi. Silver i gold to realne transformacje w SQL, wiec w UI widac przeplyw bronze -> silver -> gold.
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

URL = os.environ.get("DREMIO_URL", "http://localhost:9047").rstrip("/")
USER = os.environ.get("DREMIO_USER", "admin")
PASSWORD = os.environ.get("DREMIO_PASSWORD", "")
HDFS_HOST = os.environ.get("HDFS_HOST", "n1")
HDFS_PORT = os.environ.get("HDFS_PORT", "9000")
SOURCE = "lake"

# (folder w HDFS pod /lake, format) -> dataset fizyczny w zrodle
PHYSICAL = [
    ("bronze/flights/flights.parquet", "Parquet"),   # na klastrze loty sa w parquet (patrz lake_migrate.sh)
    ("bronze/flights/flights.csv", "Text"),          # gdyby ktos wgral csv
    ("bronze/weather/weather_hourly.csv", "Text"),   # pliki .json zostaja surowe, bez datasetu
    ("silver/flights_weather", "Parquet"),
    ("gold/baseline", "JSON"),
    ("gold/delay_by_airport_month", "Parquet"),
]

# widoki w spaces; zapytania na wynikowych kolumnach (patrz batch/train.py)
VIEWS = [
    ("bronze", "flights", f'SELECT * FROM "{SOURCE}".bronze.flights."flights.parquet"'),
    ("bronze", "weather_hourly", f'SELECT * FROM "{SOURCE}".bronze.weather."weather_hourly.csv"'),
    ("silver", "flights_weather", f'SELECT * FROM "{SOURCE}".silver.flights_weather'),
    (
        "silver",
        "weather_by_airport",
        'SELECT airport, AVG(temperature_2m) AS avg_temp, AVG(wind_speed_10m) AS avg_wind, '
        'AVG(precipitation) AS avg_precip, COUNT(*) AS flights '
        f'FROM "{SOURCE}".silver.flights_weather GROUP BY airport',
    ),
    ("gold", "baseline", f'SELECT * FROM "{SOURCE}".gold.baseline'),
    (
        "gold",
        "delay_by_airport_month",
        'SELECT airport, "month", COUNT(*) AS departures, AVG(CAST(delayed AS DOUBLE)) AS delayed_share '
        f'FROM "{SOURCE}".silver.flights_weather GROUP BY airport, "month"',
    ),
    (
        "gold",
        "worst_hours",
        'SELECT airport, "hour", day_of_week, departures, mean_departure_delay '
        f'FROM "{SOURCE}".gold.baseline WHERE departures >= 50 ORDER BY mean_departure_delay DESC',
    ),
]

TOKEN = ""


def call(method: str, path: str, body: dict | None = None, auth: bool = True, ok_missing: bool = False):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(URL + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if auth:
        req.add_header("Authorization", TOKEN)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as err:
        text = err.read().decode()
        # brak pliku w zrodle HDFS Dremio zglasza jako 500 z FileNotFoundException
        if ok_missing and (err.code in (404, 409) or "FileNotFoundException" in text):
            return None
        sys.exit(f"{method} {path} -> HTTP {err.code}: {text[:400]}")


def wait_for_ui() -> None:
    for _ in range(60):
        try:
            urllib.request.urlopen(URL + "/apiv2/server_status", timeout=5)
            return
        except Exception:
            time.sleep(5)
    sys.exit(f"Dremio nie odpowiada pod {URL} (infra/dremio.sh start)")


def login() -> None:
    global TOKEN
    first = {"userName": USER, "firstName": "Admin", "lastName": "RPBD",
             "email": "admin@example.com", "createdAt": int(time.time() * 1000), "password": PASSWORD}
    req = urllib.request.Request(URL + "/apiv2/bootstrap/firstuser", data=json.dumps(first).encode(), method="PUT")
    req.add_header("Content-Type", "application/json")
    req.add_header("Authorization", "_dremionull")
    try:
        urllib.request.urlopen(req, timeout=30)
        print("utworzono konto admina")
    except urllib.error.HTTPError:
        pass  # konto juz istnieje
    res = call("POST", "/apiv2/login", {"userName": USER, "password": PASSWORD}, auth=False)
    TOKEN = "_dremio" + res["token"]


def run_sql(sql: str) -> None:
    job = call("POST", "/api/v3/sql", {"sql": sql})["id"]
    for _ in range(120):
        state = call("GET", f"/api/v3/job/{job}")
        if state["jobState"] in ("COMPLETED", "FAILED", "CANCELED"):
            if state["jobState"] != "COMPLETED":
                sys.exit(f"SQL nie przeszedl ({state['jobState']}): {sql}\n{state.get('errorMessage', '')}")
            return
        time.sleep(1)
    sys.exit(f"SQL trwa za dlugo: {sql}")


def ensure_source() -> None:
    existing = call("GET", f"/api/v3/catalog/by-path/{SOURCE}", ok_missing=True)
    if existing:
        print(f"zrodlo {SOURCE} juz jest")
        return
    body = {
        "entityType": "source",
        "name": SOURCE,
        "type": "HDFS",
        "config": {"hostname": HDFS_HOST, "port": HDFS_PORT, "enableImpersonation": False,
                   "rootPath": "/lake", "isCachingEnabled": False},
    }
    call("POST", "/api/v3/catalog", body)
    print(f"dodano zrodlo {SOURCE} -> hdfs://{HDFS_HOST}:{HDFS_PORT}/lake")


def promote_datasets() -> None:
    for folder, fmt in PHYSICAL:
        path = "/".join([SOURCE, *folder.split("/")])
        entry = call("GET", f"/api/v3/catalog/by-path/{path}", ok_missing=True)
        if not entry:
            print(f"pomijam {folder}: brak w HDFS (uruchom infra/lake_migrate.sh albo infra/train.sh)")
            continue
        if entry.get("entityType") == "dataset":
            continue
        fmt_body = {"type": fmt}
        if fmt == "Text":
            fmt_body.update({"fieldDelimiter": ",", "extractHeader": True, "skipFirstLine": False,
                             "lineDelimiter": "\n", "quote": '"', "comment": "#", "escape": '"'})
        call("POST", f"/api/v3/catalog/{urllib.parse.quote(entry['id'], safe='')}",
             {"entityType": "dataset", "id": entry["id"], "path": entry["path"],
              "type": "PHYSICAL_DATASET", "format": fmt_body})
        print(f"dataset: {folder} ({fmt})")


def ensure_spaces() -> None:
    for name in ("bronze", "silver", "gold"):
        if call("GET", f"/api/v3/catalog/by-path/{name}", ok_missing=True):
            continue
        call("POST", "/api/v3/catalog", {"entityType": "space", "name": name})
        print(f"space: {name}")


def create_views() -> None:
    for space, name, sql in VIEWS:
        try:
            run_sql(f'CREATE OR REPLACE VDS "{space}"."{name}" AS {sql}')
            print(f"widok: {space}.{name}")
        except SystemExit as err:
            print(f"UWAGA, pomijam widok {space}.{name}: {err}")


def main() -> None:
    if not PASSWORD:
        sys.exit("ustaw DREMIO_PASSWORD")
    wait_for_ui()
    login()
    ensure_source()
    ensure_spaces()
    promote_datasets()
    create_views()
    print(f"gotowe, UI: {URL}  (login: {USER})")


if __name__ == "__main__":
    main()
