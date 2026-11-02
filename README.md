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

Start: `infra/start_cluster.sh`, kontrola: `infra/status.sh`.

## Jak uruchomic

Uzupelnia A po pierwszym przeplywie od konca do konca.
