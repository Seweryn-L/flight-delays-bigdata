# Osoba A: klaster i strumien

## Co zrobilem

- Postawilem klaster na n1-n5 (instalacja bezposrednia, bez Dockera): HDFS 3.3.6, Spark 3.5.3 standalone, Kafka 3.7.1 w trybie KRaft.
- Utworzylem tematy opensky.states, weather.current, alerts, anomalies (3 partycje, replikacja 3) i katalogi w HDFS.
- Napisalem streaming v1 (streaming/risk.py): laczy strumien samolotow i pogody, liczy ryzyko dla lotniska w oknie 15 minut i zapisuje wynik do tematu alerts.
- Napisalem generator danych testowych (streaming/gen_test_data.py) do testow bez prawdziwych producentow.

## Jak uruchomic

Wszystko na n1, w katalogu repo (np. ~/os-a). Testy na tematach z prefiksem dev-a-.

    # tematy testowe i katalog w HDFS (raz)
    for t in opensky.states weather.current alerts; do
      ~/cluster/kafka/bin/kafka-topics.sh --bootstrap-server n1:9092 --create --if-not-exists --topic dev-a-$t --partitions 3 --replication-factor 3
    done
    hdfs dfs -mkdir -p /dev/a

    # generator danych (osobna sesja tmux)
    source ~/venv-a/bin/activate
    python streaming/gen_test_data.py --prefix dev-a-

    # streaming
    spark-submit --master spark://n1:7077 \
      --total-executor-cores 8 --executor-cores 2 --executor-memory 4g \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
      streaming/risk.py --prefix dev-a- --checkpoint hdfs://n1:9000/dev/a/ckpt

    # podglad alertow
    ~/cluster/kafka/bin/kafka-console-consumer.sh --bootstrap-server n1:9092 \
      --topic dev-a-alerts --from-beginning --max-messages 5

## Parametry i decyzje

- Ryzyko = 0,5 * porywy wiatru/60 + 0,3 * opady/5 + 0,2 * zachmurzenie/100, poziomy: high >= 0,66, medium >= 0,33, low.
- Okno 15 minut, watermark 15 minut, tryb update, laczenie strumieni przez unionByName.
- Podzial rdzeni Spark (24 w klastrze): A 8, B 12, C 4.
- Klucz repo do klonowania na n1: HTTPS z tokenem tylko do odczytu, bo siec uczelni blokuje SSH do GitHuba (porty 22 i 443).

## Problemy i rozwiazania

- hdfs:/// bez adresu wywala sie w Sparku (Uri without authority). Rozwiazanie: pelny adres hdfs://n1:9000/...
- SSH do GitHuba przez port 22 i 443 sie zawiesza (blokada sieci). Rozwiazanie: HTTPS z tokenem tylko do odczytu.
- kafka-python 2.0.2 (z requirements.txt w katalogu glownym) moze nie dzialac z Pythonem 3.12 na n1. W moim kodzie uzywam confluent-kafka.

## Wyniki

- Test na danych sztucznych: alerty trafiaja do dev-a-alerts z polami ts, airport, risk, level, reason, aircraft. To sprawdza przeplyw danych, a nie jakosc ostrzezen.
- Do zrobienia: sprawdzenie znaczenia pola ts, streaming v2 z modelem od B, test odpornosci (awaria DataNode lub brokera), prawdziwe dane od C.
