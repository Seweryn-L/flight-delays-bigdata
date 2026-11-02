# Osoba B

Wiadomość na czat, po zapisie modelu: model w /models

## Co zrobiłem

Zamroziłem złącza z sekcji 3 instrukcji w `contracts/features.json`, `contracts/airports.json` i `contracts/topics.md`. Pobrałem pogodę godzinową Open-Meteo za 2015 rok dla ATL, ORD, DFW, JFK i LAX oraz zbiór lotów DOT 2015 (ten sam zestaw kolumn co Kaggle `usdot/flight-delays`, 5 819 079 wierszy). Kaggle wymaga logowania, więc plik jest kopią Parquet z Hugging Face `hsanchezp/us-dot-flight-delays-2015`.

`batch/train.py` mapuje numeryczne kody lotnisk z października 2015 z powrotem na IATA, łączy odloty z pogodą po lotnisku i godzinie lokalnej, uczy `GBTClassifier` i zapisuje normy dla osoby C. Model na klastrze leży w `/models/delay_gbt`. Zjoinowane loty są w `/data/curated/flights_weather`, normy w `/data/curated/baseline`.

`agent.ask` czyta tematy `alerts`, `anomalies` i `weather.current`. Bez Kafki korzysta z `data/fixtures`. Klucz modelu językowego jest w `.env`, poza repozytorium.

## Jak uruchomić

Na laptopie, próbka, zanim A ogłosi klaster:

```text
python batch/fetch_data.py
python batch/train.py --local --sample 50000
python -m agent "Dlaczego ATL ma dziś opóźnienia?"
```

Pełny wsad lokalnie:

```text
python batch/train.py --local
```

Na n1, po wiadomości „klaster stoi”. Nie startuje HDFS, Kafki ani Sparka. Limity rdzeni są w skrypcie.

```text
cd ~/os-b
bash batch/cluster_train.sh
```

To samo z laptopa, gdy hasło z `maszyny wirtualne.txt` jest aktualne:

```text
python batch/push_to_cluster.py
```

`spark-submit` w skrypcie:

```text
spark-submit --master spark://n1:7077 --total-executor-cores 12 --executor-cores 2 --executor-memory 8g --driver-memory 2g batch/train.py
```

## Parametry i decyzje

Etykieta w pipeline to kolumna `delayed` (`DEPARTURE_DELAY > 15`). Loty odwołane wypadają. Zatwierdzona kolejność w `contracts/features.json`: `airport`, `hour`, `day_of_week`, `month`, `temperature_2m`, `wind_speed_10m`, `wind_gusts_10m`, `precipitation`, `cloud_cover`. Bez przewoźnika i bez kolumn `*_DELAY`, `ARRIVAL_*` oraz `DEPARTURE_TIME`. Widzialności nie ma. Numery lotnisk z października 2015 są w `contracts/airports.json` jako `bts_id`.

Godzina odlotu to `SCHEDULED_DEPARTURE // 100`. Pogoda ma `timezone=auto`, więc jest w czasie lokalnym lotniska. Podział jest czasowy: trening styczeń–wrzesień, test październik–grudzień. Udział klasy „opóźniony” to około 20,8 procent, więc `GBTClassifier` dostaje `weightCol`. `StringIndexer` lotniska jest wewnątrz `PipelineModel`, razem z one-hot, więc strumień podaje surowy kod `ATL`.

Normy to liczba odlotów i średnie opóźnienie na lotnisko, godzinę i dzień tygodnia, liczone na całym roku. Osoba C używa ich jako kształtu doby, nie jako licznika do porównania z OpenSky.

Numery BTS użyte w październiku: ATL `10397`, ORD `13930`, DFW `11298`, JFK `12478`, LAX `12892`.

## Problemy i rozwiązania

W tej kopii zbioru numeryczne kody lotnisk są tylko w październiku (107 315 wierszy pięciu lotnisk). Listopad i grudzień zostały przy IATA. Bez mapowania test października byłby pusty.

Na Windowsie Spark wołał polecenie `python` ze sklepu. Skrypt ustawia `PYSPARK_PYTHON` na pełną ścieżkę interpretera.

SSH na n1 nie ma `hdfs` w `PATH`. Skrypt woła `~/cluster/hadoop/bin/hdfs` i `~/cluster/spark/bin/spark-submit`.

Python 3.12 na klastrze nie ma `numpy` ani `distutils`, a Spark 3.5.3 ich potrzebuje przy imporcie MLlib. `cluster_train.sh` robi venv w `~/os-b/venv` i instaluje `numpy<2` oraz `setuptools`. Interpreter workerów zostaje systemowy `python3`, bo venv jest tylko na n1.

Zapis metryk przez `DataFrame.write.text` uruchamiał Pythona na workerach. Metryki zapisuje sterownik, bezpośrednio do HDFS.

## Wyniki

Pięć lotnisk po filtrze: 1 268 070 wierszy. Po odrzuceniu odwołanych i złączeniu z pogodą każdy miesiąc testu ma dane (październik 106 715, listopad 99 503, grudzień 100 538).

Pogoda: pięć plików, po 8760 godzin.

Klaster, pełne dane, test październik–grudzień:

- AUC 0,629
- F1 klasy „opóźniony” 0,272
- precyzja 0,293, czułość 0,253
- trening: 744 268 bez opóźnienia, 195 001 z opóźnieniem

Próbka 50 000 na laptopie dała AUC 0,597. Próg z instrukcji to AUC powyżej 0,5. Cel 0,70 z opisu projektu nie jest osiągnięty: w cechach nie ma przewoźnika ani historii poprzedniego lotu, bo strumień tego nie poda.

## Ograniczenia

Model jest z 2015 roku. Na żywo ocenia typowy odlot z lotniska przy bieżącej pogodzie, nie konkretny rejs. OpenSky nie podaje przewoźnika, więc celowo go nie ma w `contracts/features.json`. NameNode i Spark Master stoją na n1. Agent bez `LLM_API_KEY` składa odpowiedź wprost z wiadomości tematów. Z kluczem w `.env` oddaje te same narzędzia modelowi językowemu i nadal nie podejmuje decyzji.

## Agent

```text
python -m agent "Dlaczego ATL ma dziś opóźnienia?"
```

Na klastrze, gdy Kafka stoi, w `.env` albo w środowisku:

```text
KAFKA_BOOTSTRAP_SERVERS=n1:9092
KAFKA_GROUP_ID=dev-b-agent
TOPIC_PREFIX=          # np. dev-c- do testow na tematach testowych, pusty = produkcja
LLM_API_KEY=...
```

Grupa konsumenta ma prefiks `dev-b-` i nie commituje offsetów. Odczyt Kafki idzie przez `confluent-kafka` (`kafka-python 2.0.2` nie działa z Pythonem 3.12 na n1), a gdy go nie ma, przez `kafka-python`. Interfejs dla karty dashboardu: `agent.ask(question) -> str`.

## Zmiany przed oddaniem i testy

- `batch/train.py`: zamrozony `contracts/features.json` nie ma klucza `split`, a skrypt go czytal (KeyError przy nastepnym treningu).
  Teraz domyslny podzial z instrukcji: trening styczen-wrzesien, test pazdziernik-grudzien; klucz `split` w kontrakcie dalej moze go zmienic.
- Agent: `agent.report()` i `python -m agent --raport` (poranny raport sytuacyjny z instrukcji: lotniska od najwyzszego ryzyka,
  anomalie z 12 h, pogoda). Odpowiedz podaje wiek alertu i ostrzega, gdy jest starszy niz 30 min, oraz `delay_prob`, gdy jest.
  Okno anomalii liczone od "teraz", a nie od najnowszej anomalii (wczesniej wczorajsze anomalie mogly trafic do "ostatnich 60 min").
  Blad modelu jezykowego (siec, klucz, limit) nie konczy sie wyjatkiem: odpowiedz skladana jest wprost z tematow.
  Kazdy temat czytany raz na 15 s, a nie 5 razy na pytanie.
- `.gitignore`: `data/`, `model/*/`, `.tools/`, `*.parquet` i `maszyny wirtualne.txt` (z tego pliku `push_to_cluster.py` czyta haslo).
- Testy: `python -m unittest batch.test_train` (Spark local: kontrakt, podzial, mapowanie kodow BTS, pogoda z archiwum,
  etykieta >15 min, odwolane i bez opoznienia pominiete, wagi klas, F1, model uczy sie sygnalu z porywow; 10 testow)
  i `python -m unittest agent.test_agent` (bez Kafki i modelu jezykowego: odpowiedz, okno anomalii, stary alert,
  awaria i odpowiedz modelu jezykowego, raport, odczyt Kafki z prefiksem; 11 testow).
- Kryterium z instrukcji to AUC wyzsze od 0,5 na pazdzierniku-grudniu: 0,629 je spelnia, ale model jest slaby i trzeba to napisac wprost.
