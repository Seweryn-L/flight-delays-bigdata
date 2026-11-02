"""Detektor anomalii (osoba C).

Czyta wiadomosci z tematu `opensky.states` (schemat: contracts/schemas.json) i zapisuje
wykryte anomalie w formacie tematu `anomalies`:
    {"ts", "airport", "type", "icao24", "detail"}

Reguly (progi na gorze pliku, do dostrojenia na danych):
  holding         - krazenie: suma zmian true_track > 300 stopni w 10 min, nisko, w powietrzu
  go_around       - drugi krag: zejscie ponizej ~300 m, potem dodatni vertical_rate, bez ladowania
  departure_drop  - spadek odlotow w oknie 15 min wzgledem WLASNEJ mediany z historii
                    (robust z-score < -2). Norm od B nie uzywamy, bo OpenSky widzi tylko czesc
                    samolotow (instrukcja pkt 4).

Uzycie:
  python anomalies/detector.py --file out/opensky.jsonl --out out/anomalies.jsonl
  python anomalies/detector.py --kafka          (po bramce 1; zwykly konsument, bez Sparka)
"""
import argparse
import json
import os
import re
import statistics
import sys
from collections import defaultdict, deque
from pathlib import Path

# --- progi -----------------------------------------------------------------
HOLD_WINDOW = 600        # s: okno krazenia
HOLD_TURN = 300.0        # stopnie: suma |zmian kursu| w oknie
HOLD_ALT = 4000.0        # m nad lotniskiem: krazenie liczymy tylko nisko (strefa oczekiwania)
HOLD_MIN_SAMPLES = 3     # min. liczba probek w powietrzu w oknie
HOLD_MIN_SPEED = 65.0    # m/s: srednia predkosc w oknie; wolniejsze to ogolne/smiglowce (rejsowe >= ok. 65)
GA_MIN_SPEED = 55.0      # m/s: predkosc na podejsciu (predkosc ladowania rejsowych ok. 65-80)
GA_ALT = 300.0           # m nad lotniskiem: "zszedl nisko" = prawie ladowanie
GA_DESCENT = -0.5        # m/s: probka podejscia (opadanie)
GA_CLIMB = 1.5           # m/s: wznoszenie po podejsciu
BIN = 900                # s: okno liczenia odlotow (15 min)
MIN_BINS = 8             # min. liczba pelnych okien historii (2 h), zanim regula zacznie alarmowac
Z_THRESHOLD = -2.0
MAX_HISTORY = 672        # okien na lotnisko (7 dni po 15 min)
GAP = 360                # s: przerwa w danych = producent nie dzialal; okno odrzucamy
COOLDOWN = 900           # s: ten sam alarm dla tego samego samolotu nie czesciej niz co 15 min


# Wysokosc lotniska n.p.m. [m]: OpenSky podaje wysokosc barometryczna, wiec "nisko" liczymy
# nad poziomem lotniska (ATL lezy na ok. 313 m, wiec staly prog 300 m nie mialby sensu).
AIRPORT_ELEV = {"ATL": 313.0, "ORD": 204.0, "DFW": 185.0, "JFK": 4.0, "LAX": 38.0}

# Ruch rejsowy: znak wywolawczy = 3 litery operatora + cyfry (DAL123, UAL4B). Samoloty
# ogolnego przeznaczenia (N12345) i smiglowce latajace w tym samym boxie dawaly fale
# falszywych alarmow (patrz docs/c.md), a nie wplywaja na opoznienia lotow rejsowych.
COMMERCIAL = re.compile(r"^[A-Z]{3}\d{1,4}[A-Z]{0,2}$")


def angle_diff(a, b):
    """Najkrotsza roznica katow w stopniach, w zakresie [-180, 180)."""
    return (b - a + 180.0) % 360.0 - 180.0


class Detector:
    def __init__(self, history=None):
        self.samples = defaultdict(deque)      # (airport, icao24) -> probki z ostatnich 10 min
        self.cool = {}                         # (typ, airport, icao24) -> ts ostatniego alarmu
        self.bins = {}                         # airport -> stan biezacego okna odlotow
        self.history = defaultdict(list)       # airport -> liczby odlotow z pelnych okien
        for k, v in (history or {}).items():
            self.history[k] = list(v)
        self._n = 0

    # -- wejscie ------------------------------------------------------------
    def process(self, m):
        """Przyjmuje jedna wiadomosc opensky.states, zwraca liste anomalii."""
        if not COMMERCIAL.match(m.get("callsign") or ""):
            return []                          # nie ruch rejsowy
        key = (m["airport"], m["icao24"])
        dq = self.samples[key]
        if dq and m["ts"] <= dq[-1]["ts"]:
            return []                          # duplikat / spozniona probka
        prev = dq[-1] if dq else None
        dq.append(m)
        while dq and m["ts"] - dq[0]["ts"] > HOLD_WINDOW:
            dq.popleft()
        self._n += 1
        if self._n % 2000 == 0:
            self._purge(m["ts"])
        out = []
        for rule in (self._holding, self._go_around):
            a = rule(m, dq)
            if a:
                out.append(a)
        out += self._departures(m, prev)
        return out

    # -- reguly ---------------------------------------------------------------
    def _holding(self, m, dq):
        alt = m.get("baro_altitude")
        if m["on_ground"] or alt is None or alt - AIRPORT_ELEV.get(m["airport"], 0.0) >= HOLD_ALT:
            return None
        air = [s for s in dq if not s["on_ground"] and s.get("true_track") is not None]
        if len(air) < HOLD_MIN_SAMPLES:
            return None
        speeds = [s["velocity"] for s in air if s.get("velocity") is not None]
        if not speeds or sum(speeds) / len(speeds) < HOLD_MIN_SPEED:
            return None
        total = sum(abs(angle_diff(a["true_track"], b["true_track"])) for a, b in zip(air, air[1:]))
        if total <= HOLD_TURN:
            return None
        minutes = max(1, round((air[-1]["ts"] - air[0]["ts"]) / 60))
        return self._emit(m, "holding", f"{total / 360:.1f} okrazen w {minutes} min")

    def _go_around(self, m, dq):
        vr = m.get("vertical_rate")
        if m["on_ground"] or vr is None or vr <= GA_CLIMB:
            return None
        elev = AIRPORT_ELEV.get(m["airport"], 0.0)
        samples = list(dq)[:-1]
        for i in range(len(samples) - 1, -1, -1):
            s = samples[i]
            if s["on_ground"]:
                return None                    # po ostatnim ladowaniu nic nie bylo podejsciem
            alt, svr = s.get("baro_altitude"), s.get("vertical_rate")
            if (s.get("velocity") or 0.0) < GA_MIN_SPEED:
                continue
            if alt is not None and alt - elev < GA_ALT and svr is not None and svr < GA_DESCENT:
                return self._emit(m, "go_around",
                                  f"zejscie do {alt - elev:.0f} m nad lotniskiem, potem wznoszenie {vr:.1f} m/s")
        return None

    def _departures(self, m, prev):
        a = m["airport"]
        b = m["ts"] // BIN
        st = self.bins.get(a)
        if st is None:
            st = self.bins[a] = {"bin": b, "count": 0, "dirty": True, "last_ts": m["ts"]}
        gap = m["ts"] - st["last_ts"] > GAP
        if gap:
            st["dirty"] = True
        res = []
        if b != st["bin"]:
            res = self._close_bin(a, st)
            st["bin"], st["count"], st["dirty"] = b, 0, gap
        st["last_ts"] = m["ts"]
        if prev is not None and prev["on_ground"] and m["on_ground"] is False and m["ts"] - prev["ts"] <= GAP:
            st["count"] += 1
        return res

    def _close_bin(self, airport, st):
        if st["dirty"]:
            return []                          # niepelne okno (start lub luka): ignorujemy
        x = st["count"]
        hist = self.history[airport]
        anomaly = None
        if len(hist) >= MIN_BINS:
            med = statistics.median(hist)
            mad = statistics.median(abs(h - med) for h in hist)
            z = (x - med) / max(1.4826 * mad, 1.0)
            if z < Z_THRESHOLD:
                anomaly = {"ts": (st["bin"] + 1) * BIN, "airport": airport, "type": "departure_drop",
                           "icao24": None,
                           "detail": f"{x} odlotow w 15 min, mediana {med:g} (z={z:.1f})"}
        if anomaly is None:
            hist.append(x)                     # alarmowych okien nie uczymy sie jako normy
            del hist[:-MAX_HISTORY]
        return [anomaly] if anomaly else []

    # -- pomocnicze -----------------------------------------------------------
    def _emit(self, m, typ, detail):
        k = (typ, m["airport"], m["icao24"])
        if m["ts"] - self.cool.get(k, -10 ** 12) < COOLDOWN:
            return None
        self.cool[k] = m["ts"]
        return {"ts": m["ts"], "airport": m["airport"], "type": typ, "icao24": m["icao24"], "detail": detail}

    def _purge(self, now):
        for k in [k for k, dq in self.samples.items() if not dq or now - dq[-1]["ts"] > 3600]:
            del self.samples[k]

    def dump_history(self):
        return {k: v for k, v in self.history.items()}


# --- wejscie/wyjscie -----------------------------------------------------------
def run_file(src, dst, state):
    hist = json.loads(Path(state).read_text()) if state and Path(state).exists() else None
    det = Detector(hist)
    rows = [json.loads(l) for l in open(src) if l.strip()]
    rows.sort(key=lambda r: r["ts"])
    found = []
    for r in rows:
        found += det.process(r)
    with open(dst, "w") as f:
        for a in found:
            f.write(json.dumps(a) + "\n")
    if state:
        Path(state).write_text(json.dumps(det.dump_history()))
    counts = defaultdict(int)
    for a in found:
        counts[(a["airport"], a["type"])] += 1
    span = (rows[-1]["ts"] - rows[0]["ts"]) / 60 if rows else 0
    print(f"{len(rows)} wiadomosci, {span:.0f} min danych, {len(found)} anomalii -> {dst}")
    for k, v in sorted(counts.items()):
        print(f"  {k[0]} {k[1]}: {v}")
    print("historia odlotow (pelne okna):", {k: len(v) for k, v in det.history.items()})


def run_kafka(state):
    from confluent_kafka import Consumer, Producer
    boot = os.getenv("KAFKA_BOOTSTRAP", "n1:9092,n2:9092,n3:9092")
    t_in = os.getenv("TOPIC_IN", "dev-c-opensky")            # produkcyjnie: opensky.states
    t_out = os.getenv("TOPIC_ANOMALIES", "dev-c-anomalies")  # produkcyjnie: anomalies
    hist = json.loads(Path(state).read_text()) if state and Path(state).exists() else None
    det = Detector(hist)
    c = Consumer({"bootstrap.servers": boot, "group.id": os.getenv("GROUP_ID", "dev-c-anomalies"),
                  "auto.offset.reset": "latest"})
    p = Producer({"bootstrap.servers": boot})
    c.subscribe([t_in])
    n = 0
    try:
        while True:
            msg = c.poll(1.0)
            if msg is None or msg.error():
                continue
            try:
                m = json.loads(msg.value())
            except ValueError:
                continue
            for a in det.process(m):
                p.produce(t_out, key=a["airport"], value=json.dumps(a))
                print("ANOMALIA", a, flush=True)
            p.poll(0)
            n += 1
            if state and n % 500 == 0:
                Path(state).write_text(json.dumps(det.dump_history()))
    finally:
        if state:
            Path(state).write_text(json.dumps(det.dump_history()))
        c.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", help="plik JSONL z opensky.states (tryb offline)")
    ap.add_argument("--out", default="out/anomalies.jsonl")
    ap.add_argument("--kafka", action="store_true")
    ap.add_argument("--state", default="out/departure_history.json",
                    help="plik z historia odlotow (wlasna norma), zeby przetrwala restart")
    a = ap.parse_args()
    if a.kafka:
        run_kafka(a.state)
    elif a.file:
        run_file(a.file, a.out, a.state)
    else:
        ap.error("podaj --file albo --kafka")


if __name__ == "__main__":
    main()
