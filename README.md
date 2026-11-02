# Big Data gr.2: ostrzeganie o zakloceniach lotow przez pogode

System, ktory z historii lotow i pogody uczy sie, kiedy pogoda opoznia loty, a na zywo
liczy ryzyko dla pieciu lotnisk w USA i wykrywa anomalie w ruchu samolotow.
Dzialaja dwa tory: wsad (co noc uczy model) i strumien (liczy ryzyko na biezaco).

## Uklad repozytorium

| Katalog | Wlasciciel | Co tu jest |
| --- | --- | --- |
| contracts/ | wspolny | tematy Kafki, schematy wiadomosci, lotniska, cechy modelu |
| infra/ | A | instalacja i start klastra |
| streaming/ | A | strumien Spark i generator danych testowych |
| batch/, model/, agent/ | B | wsad, model ML, agent AI |
| producers/, anomalies/ | C | producent OpenSky i Open-Meteo, reguly anomalii |
| dashboard/ | D | aplikacja Streamlit |
| docs/ | wszyscy | po jednym pliku (a.md, b.md, c.md, d.md) |

## Zasady

- Kazdy zmienia tylko swoje katalogi i pracuje na swojej galezi (os-a, os-b, os-c, os-d).
- Uslugami klastra steruje wylacznie A.
- Zmiany w contracts/ tylko po uzgodnieniu z wszystkimi.
- Do repo nie trafiaja dane, hasla, klucze API ani plik .env.
- Testy na tematach z prefiksem osoby (dev-a-, dev-b-, ...), nie na produkcyjnych.

## Klaster (maszyny n1-n5, instalacja bezposrednia)

- n1: HDFS NameNode, Spark Master, Kafka broker 1
- n2, n3: DataNode, Spark Worker, Kafka brokery 2 i 3
- n4, n5: DataNode, Spark Worker (n4: producent, n5: dashboard)

Start: `infra/start_cluster.sh`, kontrola: `infra/status.sh`, tematy: `infra/create_topics.sh`.

## Jak uruchomic (cala kolejnosc)

Adresy: n1 10.7.11.26, n2 .27, n3 .28, n4 .41, n5 .42. Z laptopa wchodzi sie na n1 (`ssh student@10.7.11.26`),
dalej `ssh n4` itd. Kazdy dlugi proces dziala w tmux, wiec przezywa wylogowanie.

| Krok | Kto | Wezel | Polecenie |
| --- | --- | --- | --- |
| 1. start klastra | A | n1 | `infra/start_cluster.sh`, kontrola `infra/status.sh` |
| 2. tematy i katalogi HDFS (raz) | A | n1 | `infra/create_topics.sh` |
| 3. model i normy (raz, po wgraniu danych) | B | n1 | `bash batch/cluster_train.sh` -> `/models/delay_gbt`, `/data/curated/baseline` |
| 4. producent i detektor anomalii | C | n4 | `producers/n4_start.sh prod` (test: `dev`), stan `producers/n4_status.sh` |
| 5. strumien ryzyka z modelem | A | n1 | polecenie ponizej |
| 6. dashboard z agentem | D | n5 | `dashboard/start.sh` (test: `dashboard/start.sh dev-c-`, bez klastra: `demo`) |
| 7. podglad | wszyscy | laptop | `ssh -L 8501:n5:8501 student@10.7.11.26`, potem http://localhost:8501 |

Strumien (krok 5, na n1, w tmux):

    PYSPARK_DRIVER_PYTHON=$HOME/venv-a/bin/python PYSPARK_PYTHON=python3 spark-submit \
      --master spark://n1:7077 --total-executor-cores 8 --executor-cores 2 --executor-memory 4g \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
      streaming/risk.py --checkpoint hdfs://n1:9000/checkpoints/streaming-v2 --model hdfs://n1:9000/models/delay_gbt

Test calego lancucha bez dotykania produkcji: wszystko z prefiksem `dev-c-` (C: `n4_start.sh dev`,
A: `streaming/risk.py --prefix dev-c- --checkpoint hdfs://n1:9000/dev/c/ckpt-1`, D: `dashboard/start.sh dev-c-`).
Pierwszy alert pojawia sie do 15 min po starcie, bo pogoda przychodzi co 15 min.

Agent z wiersza polecen: `python -m agent "Dlaczego ORD ma dzis opoznienia?"`, poranny raport `python -m agent --raport`
(z `KAFKA_BOOTSTRAP_SERVERS=n1:9092`; bez niego czyta pliki z `data/fixtures`). Raport co rano, np. na n5:
`crontab -e` i linia `0 6 * * * cd ~/RpdBd && KAFKA_BOOTSTRAP_SERVERS=n1:9092 dashboard/.venv/bin/python -m agent --raport >> out/raporty.log`.

Zatrzymanie: `producers/n4_stop.sh` (n4), `tmux kill-session -t d-dashboard` (n5), strumien `pkill -f streaming/risk.py` (n1),
klaster `infra/stop_cluster.sh` (n1, tylko A).

## Testy

Bez klastra i bez sieci, z katalogu repo:

    python -m unittest producers.test_producer anomalies.test_detector anomalies.test_real_data agent.test_agent
    python -m unittest streaming.test_risk batch.test_train      # wymaga pyspark 3.5.3 i javy, inaczej pomijane
    python -m unittest dashboard.test_dashboard                  # w srodowisku dashboardu (dashboard/requirements.txt)

Dashboard ma osobne srodowisko, bo Spark na n1 wymaga `numpy<2`, a aktualny pyarrow (Streamlit) `numpy>=2`.
