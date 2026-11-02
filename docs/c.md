# Osoba C: producenci i anomalie

## Co zrobilem
- Producent `producers/producer.py`: OpenSky co 120 s i Open-Meteo co 15 min dla ATL, ORD, DFW, JFK, LAX.
- Format wiadomosci zgodny z `contracts/schemas.json` (tematy `opensky.states` i `weather.current`).
- Dwa tryby zapisu: pliki `out/*.jsonl` (lokalnie) albo Kafka (`SINK=kafka`, po bramce 1).
- Detektor anomalii `anomalies/detector.py` (3 reguly) z testami `anomalies/test_detector.py`.
  Wyniki w formacie tematu `anomalies`: `{ts, airport, type, icao24, detail}`.

## Jak uruchomic
```
python3 -m venv .venv && source .venv/bin/activate
pip install -r producers/requirements.txt          # lokalnie wystarczy: requests python-dotenv
```
Dane logowania OpenSky (nie trafiaja do repo): plik `credentials.json` w katalogu repo
(`{"clientId": "...", "clientSecret": "..."}`) albo `~/os-c/.env` ze zmiennymi
`OPENSKY_CLIENT_ID` i `OPENSKY_CLIENT_SECRET` (wzor: `producers/.env.example`).
Bez nich producent odpytuje OpenSky anonimowo (male limity, tylko do testow).

Producent:
```
python producers/producer.py                                                            # zapis do out/*.jsonl
python producers/producer.py --replay producers/tests_data/opensky_sample.json --once   # test bez API
SINK=kafka python producers/producer.py                                                 # po bramce 1, na n4 w tmux
```
Na n4: `tmux new -s c-producer`, wlasny venv. Najpierw temat `dev-c-opensky`, po podgladzie
(`kafka-console-consumer.sh`) tematy produkcyjne `opensky.states` i `weather.current`
(zmienne `TOPIC_OPENSKY` / `TOPIC_WEATHER`).

Anomalie (zwykly konsument w Pythonie, bez Sparka, nie zajmuje rdzeni klastra):
```
python -m unittest anomalies.test_detector                                    # testy
python anomalies/detector.py --file out/opensky.jsonl --out out/anomalies.jsonl   # offline, na zebranych danych
TOPIC_IN=dev-c-opensky TOPIC_ANOMALIES=dev-c-anomalies python anomalies/detector.py --kafka   # test na Kafce
TOPIC_IN=opensky.states TOPIC_ANOMALIES=anomalies python anomalies/detector.py --kafka        # produkcyjnie
```
Tryb Kafka wymaga `pip install confluent-kafka` i `KAFKA_BOOTSTRAP` (domyslnie `n1:9092,n2:9092,n3:9092`).

## Reguly anomalii (progi na gorze `anomalies/detector.py`)
| Typ | Regula |
| --- | --- |
| `holding` | suma zmian `true_track` > 300 stopni w 10 min, samolot w powietrzu, < 4000 m nad lotniskiem, srednia predkosc >= 65 m/s |
| `go_around` | zejscie ponizej 300 m nad lotniskiem przy opadaniu (predkosc >= 55 m/s), potem `vertical_rate` > 1,5 m/s, bez `on_ground = true` pomiedzy |
| `departure_drop` | liczba przejsc `on_ground` true -> false w oknie 15 min, robust z-score < -2 wzgledem WLASNEJ mediany z historii lotniska (min. 2 h historii) |

## Parametry i decyzje
- Box lotniska = srodek +- 0,5 stopnia; 120 s x 5 lotnisk = 3600 zapytan na dobe.
- Odpowiedz 429: odstep jest podwajany; blad sieci: cykl jest pomijany, proces dziala dalej.
- Klucz API i zebrane dane nie sa w repo (zasada z README).
- Anomalie liczymy tylko dla ruchu rejsowego (znak wywolawczy: 3 litery + cyfry, np. DAL123).
- Wysokosc z OpenSky jest barometryczna, wiec "nisko" liczymy nad poziomem lotniska
  (ATL 313 m, ORD 204 m, DFW 185 m, JFK 4 m, LAX 38 m; wartosci przyblizone).
- Spadek odlotow porownujemy z wlasna mediana, nie z normami B (`/data/curated/baseline`): OpenSky
  widzi tylko czesc samolotow, wiec bezposrednie porownanie dawaloby falszywe alarmy.
  Historia jest zapisywana w `out/departure_history.json` i przezywa restart.
- Okna 15 min z przerwa w danych (producent nie dzialal) albo niepelne na starcie sa pomijane.
- Isolation Forest: nie robiony (instrukcja: tylko jesli zostanie czas).

## Problemy i rozwiazania
- Pierwsza wersja dawala 26 alarmow w 6 min danych. Przyczyna: w boxie 1x1 stopien lataja male
  samoloty (numery N...) i smiglowce, wolne (mediana 48 m/s) i zawracajace na niskiej wysokosci.
  Rejsowe lataja srednio 83 m/s. Dodany filtr na znak wywolawczy, minimalna predkosc
  i wysokosc nad lotniskiem: 0 falszywych alarmow na tych samych danych.
- Probkowanie co 120 s: pelny okrag oczekiwania (360 stopni / 2 min) moze zaliczyc zero zmiany
  kursu miedzy probkami. Regula dziala dla typowych zakretow 180 stopni; bez dokladniejszego
  probkowania nie wykryje wszystkich krazen.
- Dwa pozostale alarmy po pierwszym filtrze (znaki CXK..., BPX...) to wolne maszyny z kodem
  podobnym do rejsowego: odfiltrowane predkoscia.

## Wyniki
- Lokalny test producenta: ok. 477 samolotow na cykl dla 5 lotnisk, pogoda dla wszystkich 5.
- Detektor: 15 testow jednostkowych (dane syntetyczne) przechodzi; na 6 min prawdziwych danych
  (2412 wiadomosci) 0 alarmow.
- Ograniczenie: zebrane dane to tylko 6 minut, wiec progi NIE sa dostrojone na prawdziwych
  zdarzeniach (krazenie, drugi krag, spadek odlotow). `departure_drop` potrzebuje min. 2 h danych.
  Do zrobienia po bramce 1: godzina+ ciaglej pracy na n4, przeglad alarmow i korekta progow.
- (uzupelnic po bramce 2: wiadomosci na minute na n4, liczba wykrytych anomalii)
