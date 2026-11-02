# Osoba C: producenci i anomalie

## Co zrobilem
- Producent `producers/producer.py`: OpenSky co 120 s i Open-Meteo co 15 min dla ATL, ORD, DFW, JFK, LAX.
- Format wiadomosci zgodny z `contracts/schemas.json` (tematy `opensky.states` i `weather.current`).
- Dwa tryby zapisu: pliki `out/*.jsonl` (lokalnie) albo Kafka (`SINK=kafka`, po bramce 1).

## Jak uruchomic
```
python3 -m venv .venv && source .venv/bin/activate
pip install -r producers/requirements.txt          # lokalnie wystarczy: requests python-dotenv
```
Dane logowania OpenSky (nie trafiaja do repo): plik `credentials.json` w katalogu repo
(`{"clientId": "...", "clientSecret": "..."}`) albo `~/os-c/.env` ze zmiennymi
`OPENSKY_CLIENT_ID` i `OPENSKY_CLIENT_SECRET` (wzor: `producers/.env.example`).
Bez nich producent odpytuje OpenSky anonimowo (male limity, tylko do testow).

```
python producers/producer.py                                              # zapis do out/*.jsonl
python producers/producer.py --replay producers/tests_data/opensky_sample.json --once   # test bez API
SINK=kafka python producers/producer.py                                   # po bramce 1, na n4 w tmux
```
Na n4: `tmux new -s c-producer`, wlasny venv. Najpierw temat `dev-c-opensky`, po podgladzie
(`kafka-console-consumer.sh`) tematy produkcyjne `opensky.states` i `weather.current`
(ustawia sie je w `TOPIC_OPENSKY` / `TOPIC_WEATHER`).

## Parametry i decyzje
- Box lotniska = srodek +- 0,5 stopnia; 120 s x 5 lotnisk = 3600 zapytan na dobe.
- Odpowiedz 429: odstep jest podwajany; blad sieci: cykl jest pomijany, proces dziala dalej.
- Klucz API i zebrane dane nie sa w repo (zasada z README).

## Problemy i rozwiazania
- (uzupelnic)

## Wyniki
- Lokalny test: ok. 477 samolotow na cykl dla 5 lotnisk, pogoda dla wszystkich 5.
- (uzupelnic: wiadomosci na minute na n4, anomalie)
