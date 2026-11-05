# Warstwy medallion (bronze / silver / gold) + Dremio

Jezioro danych w HDFS ma trzy warstwy. Dremio daje do nich Web UI: **http://n5:9047** (z laptopa: tunel SSH `ssh -L 9047:n5:9047 <uzytkownik>@<bastion>` i `http://localhost:9047`).

    bronze (surowe)                 silver (polaczone, oczyszczone)        gold (produkty)
    /lake/bronze/flights   ----+
      flights.csv, airports.csv |--> /lake/silver/flights_weather ---+--> /lake/gold/baseline (normy godzina x dzien)
    /lake/bronze/weather   ----+    (join lot + pogoda, bez anulowanych,|--> /lake/gold/delay_by_airport_month
      weather_*.json, *_hourly.csv   bez brakow, etykieta delayed)       +--> /models/delay_gbt (model, czyta go strumien)

Kafka (`opensky.states`, `weather.current`, `alerts`, `anomalies`), PostgreSQL i dashboard Streamlit to sciezka operacyjna (serving), poza jeziorem.

| Warstwa | Sciezka HDFS | Format | Kto pisze |
| --- | --- | --- | --- |
| bronze | `/lake/bronze/flights`, `/lake/bronze/weather` | csv, json | `infra/train.sh` (upload surowych plikow) |
| silver | `/lake/silver/flights_weather` | parquet | `batch/train.py` (join lotow z pogoda) |
| gold | `/lake/gold/baseline` (json), `/lake/gold/delay_by_airport_month` (parquet) | json, parquet | `batch/train.py` |
| gold (model) | `/models/delay_gbt` | Spark ML | `batch/train.py` |

Sciezki sa w jednym miejscu: [common/lake.py](../common/lake.py).

## Dremio: w zrodle `lake` jest HDFS, w spaces widoki

Dremio nie trzyma plikow w spaces, tylko widoki (VDS). Dlatego dane fizyczne to zrodlo `lake` (HDFS `/lake`), a spaces `bronze`, `silver`, `gold` zawieraja widoki SQL nad nim (np. `gold.worst_hours` = najgorsze godziny z normy). Lista widokow: `VIEWS` w [infra/dremio_setup.py](../infra/dremio_setup.py).

## Uruchomienie

| Krok | Maszyna | Komenda |
| --- | --- | --- |
| 1. migracja istniejacych danych (raz) | n1 | `infra/lake_migrate.sh` (kopiuje `/data/raw`, `/data/curated` do `/lake`, niczego nie kasuje) |
| albo: nowy trening | n1 | `infra/train.sh` (zapisuje juz do `/lake`) |
| 2. instalacja Dremio (raz) | n5 | `infra/dremio.sh install` |
| 3. start | n5 | `infra/dremio.sh start` |
| 4. zrodlo, spaces, widoki (raz) | n5 | wpisz `DREMIO_PASSWORD=...` do `.env`, potem `infra/dremio.sh setup` |
| kontrola | n5 | `infra/dremio.sh status` |

Haslo admina trzymamy tylko w `.env` (poza gitem). Dremio dostaje domyslnie 4 GB sterty i 4 GB direct (`DREMIO_HEAP_MB`, `DREMIO_DIRECT_MB`); n5 ma tez dashboard, wiec jesli brakuje RAM, zmniejsz je albo uzyj innego wezla (`DREMIO_URL`/host w skryptach).

## Pokaz w UI

1. Zrodlo `lake` -> foldery `bronze`, `silver`, `gold` (to ten sam widok co w HDFS, ale z podgladem danych i schematem).
2. Space `bronze` -> `flights`: surowe loty. Space `silver` -> `flights_weather`: te same loty po polaczeniu z pogoda.
3. Space `gold` -> `worst_hours`: wynik biznesowy. Zakladka *Lineage / Graph* pokazuje, z czego widok powstal.
4. SQL Runner: `SELECT airport, COUNT(*) FROM silver.flights_weather GROUP BY airport`.

## Stan sprawdzenia

Skrypty (`infra/dremio.sh`, `infra/dremio_setup.py`, `infra/lake_migrate.sh`) zostaly napisane bez dostepu do klastra i **nie byly uruchomione**. Pierwsze uruchomienie na n5 moze wymagac poprawek, zwlaszcza: nazwa archiwum Dremio (`DREMIO_URL`), pola zrodla HDFS w API (`ensure_source`) i pamiec. Testy `batch/test_train.py` wymagaja Javy lokalnie (5 z 10 konczy sie bledem takze przed zmianami).
