# Early Warning System for Weather-Related Flight Disruptions

Team project for the **Big Data** course (Military University of Technology, Faculty of Cybernetics). Using historical flight and weather data, we train a model that predicts when weather delays departures. In real time we compute the risk for 5 US airports (ATL, ORD, DFW, JFK, LAX), detect traffic anomalies and show everything on a dashboard with an AI assistant.

## Data flow

    OpenSky + Open-Meteo --> [producers] --> Kafka: opensky.states, weather.current
                                                  |-> [anomalies] --> Kafka: anomalies
                                                  |-> [streaming + model] --> Kafka: alerts
    DOT 2015 + historical weather --> [batch] --> HDFS /models/delay_gbt (model), /lake/gold/baseline (baselines)
    Kafka: alerts, anomalies, weather.current --> [dashboard] + [agent]

## Modules

| Directory | Purpose |
| --- | --- |
| contracts/ | shared contracts: Kafka topics, message schemas, airports, model features |
| infra/ | cluster installation and startup, topics, running each stage (.sh scripts) |
| producers/ | fetches OpenSky (every 120 s) and Open-Meteo (every 4 min), sends to Kafka |
| batch/ | data download, joining flights with weather, GBT model training, traffic baselines |
| streaming/ | Spark Structured Streaming: 5-min windows, weather risk + delay probability from the model |
| anomalies/ | rules: holding patterns, go-arounds, drop in departures |
| agent/ | duty officer assistant: read-only tools, optional LLM |
| dashboard/ | Streamlit: 4 visualizations and a question box for the agent |
| storage/ | writes alerts, anomalies and weather from Kafka to PostgreSQL (history) |
| common/ | shared data access (PostgreSQL, Kafka or demo data) |
| docs/ | MODEL.md (model results), ZARZAD.md (non-technical overview), MEDALLION.md (bronze/silver/gold layers); project documentation (in Polish) |

## Cluster (n1–n5, bare-metal installation, no Docker)

- n1: HDFS NameNode, Spark Master, Kafka 1; training and streaming are launched here
- n2, n3: DataNode, Spark Worker, Kafka 2 and 3
- n4: DataNode, Spark Worker, producer and anomaly detector
- n5: DataNode, Spark Worker, dashboard (port 8501)

## Running (in order)

The repo is cloned on every machine that runs something (n1, n4, n5). An optional `dev-` prefix in each step uses test topics.

| Step | Machine | Command |
| --- | --- | --- |
| 1. cluster | n1 | `infra/start_cluster.sh`, check: `infra/status.sh` |
| 2. topics | n1 | `infra/create_topics.sh` |
| 3. model (batch) | n1 | `infra/train.sh` (needs `data/raw/...`, see `batch/fetch_data.py`) |
| 4. stream | n1 | `infra/stream.sh` (in tmux) |
| 5. live data | n4 | `infra/ingest.sh start` (stop: `stop`, check: `status`) |
| 5b. database (once) | n5 | `infra/db_setup.sh` (sudo), then put `PG_DSN=...` in `.env` on n4 and n5 |
| 6. dashboard | n5 | `infra/dashboard.sh` -> http://n5:8501 |
| 7. live lake layers | n1 | `infra/lake_stream.sh` (in tmux): Kafka -> bronze/silver/gold in HDFS -> PostgreSQL, see `docs/MEDALLION.md` |

Without a cluster (demo): `pip install -r requirements.txt && python -m common.demo_data && streamlit run dashboard/app.py`.
Assistant: `python -m agent "Dlaczego ORD ma opoznienia?"` ("Why is ORD delayed?").

Configuration: `.env` (template: `.env.example`): Kafka, topic prefix, OpenSky and LLM keys. `.env`, data and keys are never committed.

## Known limitations

- Model: AUC 0.63 (the 0.70 target is not reachable with features available in the stream), details in `docs/MODEL.md`.
- Anomaly thresholds were tuned on a short dataset and need review after a longer live run.
- The assistant only reads data and gives advice; decisions are made by a human.

