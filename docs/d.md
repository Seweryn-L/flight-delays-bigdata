# Osoba D: dashboard

## Co jest zrobione
- `dashboard/app.py`: aplikacja Streamlit dla dyzurnego. Czyta tematy `alerts`, `anomalies` i `weather.current`
  (format z `contracts/schemas.json`) i odswieza sie sama (domyslnie co 30 s).
- `dashboard/data.py`: odczyt danych (Kafka albo pliki `.jsonl`) i przygotowanie tabel. Bez Streamlita, testowalne osobno.
- `dashboard/demo.py`: sztuczne dane do pokazu bez klastra (6 h, burza nad ORD, deszcz w JFK).
- `dashboard/start.sh`: start w sesji tmux `d-dashboard` (tryb produkcyjny, testowy z prefiksem albo demo).
- `dashboard/test_dashboard.py`: 13 testow, w tym uruchomienie calej aplikacji (Streamlit AppTest) i pytanie do agenta.

## Co widac na ekranie
1. Karta dla kazdego lotniska: ryzyko z ostatniego alertu, poziom (niskie/srednie/wysokie, kolor), powod, liczba samolotow
   w okolicy, `delay_prob` z modelu B (jesli jest), biezaca pogoda, liczba anomalii w oknie, wiek alertu.
   Gdy ostatni alert jest starszy niz 30 min, karta pokazuje ostrzezenie "brak swiezych alertow".
2. Wykres ryzyka w czasie dla 5 lotnisk z progami 0,33 i 0,66 (te same co w strumieniu A).
3. Wykres `delay_prob` (zwiniety, bo model jest slaby, patrz nizej).
4. Anomalie: os czasu (typ = kolor i ksztalt), liczba wedlug lotniska i typu, tabela ostatnich 50 z godzina UTC i lokalna.
5. Samoloty w okolicy lotnisk z `opensky.states` (wymaganie z instrukcji): ostatnia pozycja kazdego samolotu z 5 min
   w boxie lotniska, kolor = wysokosc, ksztalt = w powietrzu / na ziemi, czerwony pierscien = samolot z tematu `anomalies`.
6. Pogoda: porywy i opady w czasie.
7. Agent B: pole na pytanie (`agent.ask()`) i przycisk "Raport poranny" (`agent.report()`).

W panelu bocznym: zrodlo (Kafka albo pliki), prefiks tematow, okno czasu (1-24 h), wybor lotnisk, czestosc odswiezania.

## Jak uruchomic
Na klastrze (np. n5, z katalogu repo, wymaga Pythona 3 i tmux):
```
dashboard/start.sh              # tematy produkcyjne alerts, anomalies, weather.current
dashboard/start.sh dev-a-       # tematy testowe A (dev-a-alerts itd.)
dashboard/start.sh demo         # bez Kafki, sztuczne dane
tmux kill-session -t d-dashboard   # zatrzymanie
```
Podglad z laptopa przez tunel przez n1 (port 8501 nie musi byc otwarty na zewnatrz):
```
ssh -L 8501:n5:8501 student@10.7.11.26
```
i w przegladarce `http://localhost:8501`. Jesli dashboard dziala na innym wezle, zamiast `n5` jego nazwa.

Lokalnie, bez klastra:
```
python3 -m venv dashboard/.venv && . dashboard/.venv/bin/activate
pip install -r dashboard/requirements.txt
python dashboard/demo.py                    # zapis do out/demo
streamlit run dashboard/app.py              # domyslnie czyta out/demo
python -m unittest dashboard.test_dashboard
```
Zmienne: `KAFKA_BOOTSTRAP` (np. `n1:9092,n2:9092,n3:9092`), `TOPIC_PREFIX` (np. `dev-a-`),
`DASHBOARD_DATA` (katalog z `alerts.jsonl`, `anomalies.jsonl`, `weather.current.jsonl`).

## Decyzje
- Odczyt z Kafki bez grupy konsumentow w sensie zatwierdzania: przy kazdym odswiezeniu dashboard bierze ostatnie
  2000 wiadomosci z kazdej partycji (`assign` + przesuniecie od konca), nic nie zatwierdza i nie przeszkadza innym czytelnikom.
  Wynik jest trzymany w pamieci podrecznej 10 s, zeby kilka otwartych kart nie obciazalo Kafki.
- Biblioteka `confluent-kafka`, a nie `kafka-python`: `kafka-python 2.0.2` ma problem z Pythonem 3.12 na n1.
- Agent B dostaje te same dane co dashboard: w procesie dashboardu funkcja odczytu agenta (`agent.tools._rows`)
  jest podmieniana na zrodlo dashboardu (kazdy temat czytany raz na pytanie), a zegar agenta (`agent.tools.CLOCK`) na "teraz" dashboardu. Dzieki temu agent dziala tez w trybie demo i bez `kafka-python`.
  Kod B nie jest zmieniany. Jesli B zmieni nazwe tej funkcji, podmiana przestanie dzialac i agent wroci do swojego odczytu.
- Pole `ts` w alercie to czas wyslania (strumien A wysyla aktualizacje okna 15 min co 30 s), wiec na wykresie
  z kazdego przedzialu 15 min zostaje ostatni alert. Karty pokazuja zawsze najnowszy alert.
- W trybie plikow "teraz" to czas najnowszej wiadomosci, zeby zrzut sprzed godziny nie wygladal na brak danych.
  W trybie Kafka "teraz" to zegar serwera, wiec stare dane widac jako ostrzezenie na karcie.
- Pole `delay_prob` jest opcjonalne (strumien v2 A). Jego brak nie psuje widoku.
- Pozycje samolotow: dashboard czyta ostatnie 2000 wiadomosci z kazdej partycji `opensky.states` (ok. 10 min ruchu z 5 lotnisk).
- Srodowisko dashboardu jest osobne (`dashboard/.venv`): aktualny pyarrow wymaga `numpy>=2`, a Spark na n1 `numpy<2`.
- Dane demo sa zmyslone. Ryzyko w demo liczone jest tym samym wzorem co w `streaming/risk.py`, zeby liczby byly spojne
  z pogoda, a opisy anomalii maja ten sam format co detektor C. Demo nie jest wynikiem systemu i nie moze isc do raportu jako wynik.

## Ograniczenia
- Sprawdzone na danych demo i na atrapie Kafki (testy). Na zywej Kafce klastra jeszcze nie uruchomione.
- Ryzyko to reguly A na pogodzie (wagi wymyslone przez nas), a `delay_prob` pochodzi z modelu B o AUC 0,63.
  Dashboard tylko je pokazuje, nie poprawia ich jakosci. Opis w panelu bocznym mowi to wprost.
- Brak logowania do dashboardu: kazdy, kto ma tunel do wezla, widzi dane. Dla projektu wystarczy, w produkcji nie.
- Osie czasu sa w strefie przegladarki, godziny lokalne lotnisk sa w kartach i tabeli anomalii.

## Wyniki
(uzupelnic po uruchomieniu na klastrze: czy karty pokazuja wszystkie 5 lotnisk, opoznienie od alertu do ekranu)
