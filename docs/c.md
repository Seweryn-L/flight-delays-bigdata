# Osoba C: producenci i anomalie

## Co zrobilem
- Producent `producers/producer.py`: OpenSky co 120 s i Open-Meteo co 15 min dla ATL, ORD, DFW, JFK, LAX.
  Format wiadomosci zgodny z `contracts/schemas.json` (tematy `opensky.states` i `weather.current`).
  Zapis do plikow `out/*.jsonl` albo na Kafke (`--sink kafka`), tematy testowe `dev-c-*` albo produkcyjne (`--prod`).
- Detektor anomalii `anomalies/detector.py` (3 reguly), zwykly konsument w Pythonie: czyta `opensky.states`
  i `weather.current`, zapisuje do `anomalies`.
- Skrypty uruchomieniowe na n4: `producers/n4_start.sh`, `n4_stop.sh`, `n4_status.sh`.
- Testy (bez klastra i bez sieci): `producers/test_producer.py`, `anomalies/test_detector.py`,
  `anomalies/test_real_data.py`.

## Jak uruchomic na n4 (dla osoby wdrazajacej)
Wymagania: Python 3, `tmux`, dostep do Kafki (n1-n3:9092) z n4. Bramka 1 (klaster stoi) musi byc przejsta,
a tematy produkcyjne utworzone przez A (`opensky.states`, `weather.current`, `anomalies`).

1. `git clone https://github.com/makowski-michal/RpdBd.git && cd RpdBd` (galaz `main`).
2. Dane logowania OpenSky skopiowac **recznie** (nie sa w repo): plik `credentials.json` w katalogu repo
   w formacie `{"clientId": "...", "clientSecret": "..."}` albo plik `~/os-c/.env` ze zmiennymi
   `OPENSKY_CLIENT_ID` i `OPENSKY_CLIENT_SECRET` (wzor: `producers/.env.example`).
   Bez nich producent odpytuje OpenSky anonimowo (male limity wspolne dla adresu uczelni: tylko do testow).
3. Start na tematach testowych (`dev-c-opensky.states`, `dev-c-weather.current`, `dev-c-anomalies`; A lub C tworzy je wczesniej):
   `producers/n4_start.sh dev`
4. Sprawdzenie: `producers/n4_status.sh` oraz podglad tematu
   `kafka-console-consumer.sh --bootstrap-server n1:9092 --topic dev-c-opensky.states --max-messages 5`.
   W logu producenta maja byc linie `ATL: NN samolotow` ... `LAX: NN samolotow` co 2 minuty i `pogoda ok` co 15.
5. Po poprawnym podgladzie przelaczenie na produkcje: `producers/n4_stop.sh && producers/n4_start.sh prod`.
6. Zatrzymanie: `producers/n4_stop.sh`. Podglad na zywo: `tmux attach -t c-producer` (wyjscie: Ctrl+B, potem D).

### Test calego lancucha C -> A -> D na tematach testowych
Nazwy tematow testowych C sa takie, jak oczekuje strumien A (`<prefiks>opensky.states`, `<prefiks>weather.current`),
wiec caly przeplyw dziala z jednym prefiksem `dev-c-`:
1. A tworzy tematy `dev-c-opensky.states`, `dev-c-weather.current`, `dev-c-anomalies` i `dev-c-alerts`.
2. C (n4): `producers/n4_start.sh dev` (producent i detektor).
3. A (n1): `streaming/risk.py --prefix dev-c- --checkpoint hdfs://n1:9000/dev/c/ckpt-1` (zapis do `dev-c-alerts`).
4. D (n5): `dashboard/start.sh dev-c-` (czyta `dev-c-alerts`, `dev-c-anomalies`, `dev-c-weather.current`).
Pierwszy alert pojawia sie do 15 min po starcie (pogoda przychodzi co 15 min, strumien czyta od biezacego miejsca).

Skrypt sam tworzy `.venv`, instaluje zaleznosci (`requests`, `python-dotenv`, `confluent-kafka`), uruchamia dwie
sesje tmux (`c-producer`, `c-anomalies`) i zapisuje logi do `out/`. Normy od B (`/data/curated/baseline`) pobiera
sam, jesli `hdfs` jest dostepny, albo z `BASELINE=sciezka/do/pliku`. Bez norm detektor dziala, tylko regula
`departure_drop` czeka dluzej (patrz nizej).

Kryterium z instrukcji: producent dziala co najmniej godzine bez przerwy dla wszystkich 5 lotnisk, a temat
`anomalies` dostaje wpisy z co najmniej jednej reguly na prawdziwych danych.

## Jak uruchomic lokalnie
```
python3 -m venv .venv && source .venv/bin/activate
pip install requests python-dotenv                  # lokalnie; do Kafki dodatkowo confluent-kafka
python producers/producer.py                                                            # zapis do out/*.jsonl
python producers/producer.py --replay producers/tests_data/opensky_sample.json --once   # test bez API
python anomalies/detector.py --file out/opensky.jsonl --weather out/weather.jsonl       # anomalie offline
python -m unittest anomalies.test_detector producers.test_producer anomalies.test_real_data   # testy
```

## Reguly anomalii (progi na gorze `anomalies/detector.py`)
| Typ | Regula |
| --- | --- |
| `holding` | suma zmian `true_track` > 300 stopni w 10 min, samolot w powietrzu, < 4000 m nad lotniskiem, srednia predkosc >= 65 m/s |
| `go_around` | zejscie ponizej 300 m nad lotniskiem przy opadaniu (predkosc >= 55 m/s), potem `vertical_rate` > 1,5 m/s, bez `on_ground = true` pomiedzy |
| `departure_drop` | liczba przejsc `on_ground` true -> false w oknie 15 min, robust z-score < -2 wzgledem wlasnej mediany z historii lotniska |

Format wpisu w `anomalies`: `{ts, airport, type, icao24, detail}`. Dla `departure_drop` `icao24` jest `null`
(anomalia calego lotniska). Jesli w `weather.current` sa porywy >= 40 km/h albo opady >= 1 mm, opis (`detail`)
dostaje dopisek `| pogoda: porywy ... km/h, opady ... mm`. Agent B i dashboard D czytaja `type` i `detail`.

### Spadek odlotow a pora doby
Mediana ze wszystkich pol godzin dawalaby co noc fałszywe alarmy (noca odlotow jest naturalnie malo). Dlatego:
- **z normami B** (`--baseline`): normy daja tylko ksztalt doby (godzina lokalna x dzien tygodnia, wzgledem sredniej
  lotniska); okno jest dzielone przez ten ksztalt, a o porach, gdy B widzi < 10% sredniej godziny, w ogole go nie
  oceniamy. Poziom (ile samolotow widzi OpenSky) pochodzi z wlasnej historii, bo OpenSky widzi tylko czesc ruchu.
  Pierwszy alarm po 2 godzinach pracy.
- **bez norm B**: porownujemy tylko z oknami z tej samej godziny doby (min. 8, czyli ok. 2 doby pracy).
Historia jest w `out/departure_history.json` i przezywa restart. Zmiana trybu (z/bez norm) kasuje ja automatycznie.

## Parametry i decyzje
- Box lotniska = srodek +- 0,5 stopnia; 120 s x 5 lotnisk = 3600 zapytan na dobe (limit 4000 kredytow).
- Odpowiedz 429: czekamy tyle, ile podaje naglowek OpenSky (`X-Rate-Limit-Retry-After-Seconds`), a bez niego
  podwajamy odstep (max 1 h). Blad sieci: cykl jest pomijany, proces dziala dalej. SIGTERM/Ctrl+C konczy czysto.
- Klucz API i zebrane dane nie sa w repo (zasada z README).
- Anomalie liczymy tylko dla ruchu rejsowego (znak wywolawczy: 3 litery + cyfry, np. DAL123).
- Wysokosc z OpenSky jest barometryczna, wiec "nisko" liczymy nad poziomem lotniska
  (ATL 313 m, ORD 204 m, DFW 185 m, JFK 4 m, LAX 38 m; wartosci przyblizone).
- Godzine lokalna liczymy w strefie lotniska (ATL, JFK: New York; ORD, DFW: Chicago; LAX: Los Angeles).
- Okna 15 min z przerwa w danych (producent nie dzialal) albo niepelne na starcie sa pomijane.
- Detektor nie uzywa Sparka (danych jest malo), wiec nie zajmuje rdzeni klastra. Gdyby trzeba go bylo uruchamiac
  przez `spark-submit`, limit dla C to `--total-executor-cores 4 --executor-cores 2 --executor-memory 4g`.
- Isolation Forest i anomalie z opisu projektu poza instrukcja (nietypowa trasa, kumulacja opoznien): nie robione.

## Problemy i rozwiazania
- Pierwsza wersja dawala 26 alarmow w 6 min danych. Przyczyna: w boxie 1x1 stopien lataja male
  samoloty (numery N...) i smiglowce, wolne (mediana 48 m/s) i zawracajace na niskiej wysokosci.
  Rejsowe lataja srednio 83 m/s. Dodany filtr na znak wywolawczy, minimalna predkosc
  i wysokosc nad lotniskiem: 0 falszywych alarmow na tych samych danych.
- Spadek odlotow bez uwzglednienia pory doby dawalby fałszywe alarmy co noc: test jednostkowy
  `test_night_lull_is_not_a_drop` pilnuje, zeby tak nie bylo.
- Probkowanie co 120 s: pelny okrag oczekiwania (360 stopni / 2 min) moze zaliczyc zero zmiany
  kursu miedzy probkami. Regula dziala dla typowych zakretow 180 stopni; bez dokladniejszego
  probkowania nie wykryje wszystkich krazen.

## Wyniki
- Lokalny test producenta: ok. 477 samolotow na cykl dla 5 lotnisk, pogoda dla wszystkich 5.
- Testy: 50+ testow jednostkowych (bez sieci i bez Kafki, z atrapami `confluent_kafka`) przechodzi.
  Na 6 min prawdziwych danych (2412 wiadomosci) 0 alarmow, a wstrzyknieta krazaca maszyna i drugi krag sa
  znalezione wsrod prawdziwego ruchu bez zadnych dodatkowych alarmow.
- Ograniczenie: progi sa dobrane na 6 min danych i testach syntetycznych, wiec NIE sa dostrojone na prawdziwych
  krazeniach, drugich kregach i spadkach odlotow. Po godzinie+ pracy na n4: przejrzec `out/c-anomalies.log`
  i skorygowac progi na gorze `anomalies/detector.py`.
- Nie sprawdzone na zywej Kafce (nie bylo jej dostepnej); sciezka Kafka jest testowana na atrapach.
- (uzupelnic po bramce 2: wiadomosci na minute na n4, liczba wykrytych anomalii)
