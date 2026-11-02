# Tematy Kafki

Wszystkie tematy: 3 partycje, replikacja 3. Tworzy je tylko osoba A.
Czas w sekundach unixowych UTC (`ts`). Jednostki jak w API: OpenSky w metrach, m/s i stopniach, Open-Meteo w C, km/h i mm.
Przyklady wiadomosci w `schemas.json`, lotniska w `airports.json`.

| Temat | Pisze | Czyta | Klucz | Zawartosc |
| --- | --- | --- | --- | --- |
| opensky.states | C | A, C | icao24 | stan jednego samolotu w boxie lotniska |
| weather.current | C | A | airport | biezaca pogoda lotniska |
| alerts | A | D (dashboard), B (agent) | airport | ryzyko zaklocen |
| anomalies | C | D (dashboard), B (agent) | airport | wykryta anomalia |

Testy na tematach z prefiksem osoby: dev-a-, dev-b-, dev-c-, dev-d-.
Zmiana tego pliku albo schematow tylko po uzgodnieniu z wszystkimi.
