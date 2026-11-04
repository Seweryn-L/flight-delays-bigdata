"""Odpowiedzi agenta bez LLM: rozpoznanie intencji pytania i gotowe odpowiedzi z narzędzi (markdown).

Wszystkie odpowiedzi dotyczą okna czasu (minutes) i wybranych lotnisk, które podaje dashboard;
okno można nadpisać w samym pytaniu ("z ostatnich 30 min", "z 3 godzin").
"""
from __future__ import annotations

import re

from agent.tools import AIRPORTS, airport_status, ranking, recent_anomalies, risk_trend
from common.data import demo_mode
from common.text import airport_label, anomaly_name, detail_pl, level_name, reason_name

PATTERNS = {   # wyrażenia regularne, żeby łapać odmianę: Atlanta, Atlantę, w Atlancie, Chicago, Nowy Jork...
    "ATL": r"\batl\b|atlan",
    "ORD": r"\bord\b|chicag|o'?hare",
    "DFW": r"\bdfw\b|dalla|fort worth",
    "JFK": r"\bjfk\b|now\w* jork|new york|kennedy",
    "LAX": r"\blax\b|los angeles",
}
TREND = {"rosnie": "rośnie", "spada": "spada", "stabilnie": "stabilnie"}
ARROW = {"rosnie": "↑", "spada": "↓", "stabilnie": "→"}
DISCLAIMER = "_To podpowiedź z danych, decyzję podejmuje dyżurny._"


# ---------------------------------------------------------------- pomocnicze
def pct(x) -> str:
    return "brak" if x is None else f"{x * 100:.0f}%"


def window_label(minutes: int) -> str:
    return f"{minutes // 60} h" if minutes % 60 == 0 and minutes >= 120 else f"{minutes} min"


def minutes_in(question: str, default: int) -> int:
    """Okno z pytania, a jeśli go nie ma, okno z panelu bocznego."""
    ql = question.lower()
    m = re.search(r"(\d+)\s*(min|godz|h\b)", ql)
    if m:
        return max(5, int(m.group(1)) * (1 if m.group(2) == "min" else 60))
    if "pół godziny" in ql or "pol godziny" in ql:
        return 30
    if re.search(r"ostatni\w*\s+godzin", ql):
        return 60
    if re.search(r"\bdob[aęy]\b", ql):
        return 1440
    return default


def airports_in(question: str) -> list[str]:
    ql = question.lower()
    return [code for code in AIRPORTS if re.search(PATTERNS[code], ql)]


def _pool(airports) -> list[dict]:
    return [r for r in ranking() if r["airport"] in airports]


def _anomaly_summary(an: list[dict]) -> str:
    kinds = dict.fromkeys(x["type"] for x in an)
    return ", ".join(f"{anomaly_name(k).lower()} ×{sum(1 for x in an if x['type'] == k)}" for k in kinds)


def _stale_note(st: dict) -> list[str]:
    age = st.get("alert_age_min") or 0
    return [f"- ⚠ Dane nieświeże: ostatni alert sprzed {age} min (czy działa strumień?)"] if age > 15 and not demo_mode() else []


# ---------------------------------------------------------------- odpowiedzi
def _why_lines(a: str, minutes: int) -> list[str]:
    st, tr, an = airport_status(a), risk_trend(a, minutes), recent_anomalies(a, minutes)
    al, w = st["alert"], st["weather"]
    if not al:
        return [f"**{airport_label(a)}**: brak alertów."]
    dp = al.get("delay_prob")
    head = f"**{airport_label(a)}**: szansa opóźnienia **{pct(dp)}**"
    if tr.get("direction"):
        head += f", trend {TREND[tr['direction']]}"
    lines = [head]
    lines += _stale_note(st)
    if dp is not None and tr.get("avg") is not None:
        diff = (dp - tr["avg"]) * 100
        rel = ("na poziomie średniej" if abs(diff) < 1
               else f"{abs(diff):.0f} pkt proc. {'powyżej' if diff > 0 else 'poniżej'} średniej")
        lines.append(f"- Na tle okna {window_label(minutes)}: {rel} ({pct(tr['avg'])}).")
    lines.append(f"- Wpływ pogody: **{al['risk'] * 100:.0f}%** ({level_name(al['level'])}; "
                 f"główny czynnik: {reason_name(al['reason'])}).")
    if w:
        g, p, c = (w.get("wind_gusts_10m") or 0), (w.get("precipitation") or 0), (w.get("cloud_cover") or 0)
        parts = [f"porywy {g:.0f} km/h → {min(g / 60, 1) * 50:.0f} pkt",
                 f"opady {p:.1f} mm → {min(p / 5, 1) * 30:.0f} pkt",
                 f"zachmurzenie {c:.0f}% → {min(c / 100, 1) * 20:.0f} pkt"]
        lines.append("- Z czego składa się wpływ pogody (max 50 + 30 + 20 pkt): " + "; ".join(parts) + ".")
    if an:
        lines.append(f"- Anomalie ({window_label(minutes)}): {_anomaly_summary(an)}.")
        for x in an[-3:]:
            lines.append(f"  - {anomaly_name(x['type'])}: {detail_pl(x['detail'])}")
    else:
        lines.append(f"- Anomalie ({window_label(minutes)}): brak.")
    risk = al["risk"]
    if risk >= 0.66:
        verdict = "Pogoda wyraźnie utrudnia ruch."
    elif risk >= 0.33:
        verdict = "Pogoda częściowo utrudnia ruch."
    elif dp is not None and dp >= 0.35:
        verdict = ("Szansa opóźnienia jest podwyższona mimo spokojnej pogody: model uwzględnia też porę dnia, "
                   "dzień tygodnia, miesiąc i typowe obciążenie lotniska.")
    else:
        verdict = "Pogoda nie jest głównym problemem."
    if an and risk < 0.33:
        verdict += " Są jednak anomalie w ruchu, warto je sprawdzić."
    lines.append(f"- **Wniosek:** {verdict}")
    return lines


def ranking_answer(minutes: int, airports) -> str:
    rank = _pool(airports)
    lines = [f"**Ranking zagrożenia opóźnieniami** (szansa, że odlot spóźni się o ponad 15 min):", ""]
    for i, r in enumerate(rank, 1):
        lines.append(f"{i}. **{airport_label(r['airport'])}**: {pct(r['delay_prob'])} ({level_name(r['level'])})")
    lines += ["", "**Najbardziej zagrożone:**"] + _why_lines(rank[0]["airport"], minutes) + ["", DISCLAIMER]
    return "\n".join(lines)


def why_answer(codes: list[str], minutes: int, airports) -> str:
    lines = [f"Analiza dla okna: {window_label(minutes)}.", ""]
    for a in codes:
        lines += _why_lines(a, minutes) + [""]
    return "\n".join(lines + [DISCLAIMER])


def compare_answer(codes: list[str], minutes: int) -> str:
    cols = [airport_label(a) for a in codes]
    rows = {"Szansa opóźnienia": [], "Wpływ pogody": [], "Porywy": [], "Opady": [], "Samoloty w pobliżu": [],
            "Trend": [], "Anomalie": []}
    for a in codes:
        st, tr, an = airport_status(a), risk_trend(a, minutes), recent_anomalies(a, minutes)
        al, w = st["alert"] or {}, st["weather"] or {}
        rows["Szansa opóźnienia"].append(pct(al.get("delay_prob")))
        rows["Wpływ pogody"].append(pct(al.get("risk")))
        rows["Porywy"].append(f"{w['wind_gusts_10m']:.0f} km/h" if w else "brak")
        rows["Opady"].append(f"{w['precipitation']:.1f} mm" if w else "brak")
        rows["Samoloty w pobliżu"].append(str(al.get("aircraft", "brak")))
        rows["Trend"].append(TREND.get(tr.get("direction"), "brak"))
        rows["Anomalie"].append(str(len(an)))
    lines = [f"**Porównanie** (okno: {window_label(minutes)})", "",
             "| | " + " | ".join(cols) + " |", "|---|" + "---|" * len(cols)]
    lines += [f"| {k} | " + " | ".join(v) + " |" for k, v in rows.items()]
    return "\n".join(lines + ["", DISCLAIMER])


def weather_answer(codes: list[str]) -> str:
    lines = ["**Bieżąca pogoda na lotniskach**", "",
             "| Lotnisko | Porywy | Opady | Zachmurzenie | Temperatura | Wpływ pogody |", "|---|---|---|---|---|---|"]
    for a in codes:
        st = airport_status(a)
        w, al = st["weather"], st["alert"] or {}
        if not w:
            lines.append(f"| {airport_label(a)} | brak danych | | | | |")
            continue
        lines.append(f"| {airport_label(a)} | {w['wind_gusts_10m']:.0f} km/h | {w['precipitation']:.1f} mm | "
                     f"{w['cloud_cover']:.0f}% | {w['temperature_2m']:.0f} °C | {pct(al.get('risk'))} |")
    return "\n".join(lines + ["", DISCLAIMER])


def trend_answer(codes: list[str], minutes: int) -> str:
    lines = [f"**Trend szansy opóźnienia** (okno: {window_label(minutes)})", ""]
    for a in codes:
        tr = risk_trend(a, minutes)
        if tr.get("points", 0) < 2 or tr.get("change") is None:
            lines.append(f"- **{airport_label(a)}**: za mało danych w tym oknie.")
            continue
        lines.append(f"- {ARROW[tr['direction']]} **{airport_label(a)}**: {TREND[tr['direction']]} "
                     f"({pct(tr['from'])} → {pct(tr['to'])}, {tr['change'] * 100:+.0f} pkt proc.)")
    return "\n".join(lines + ["", DISCLAIMER])


def anomalies_answer(codes: list[str], minutes: int) -> str:
    lines = [f"**Anomalie w ruchu** (okno: {window_label(minutes)})", ""]
    total = 0
    for a in codes:
        an = recent_anomalies(a, minutes)
        total += len(an)
        if an:
            lines.append(f"- **{airport_label(a)}**: {_anomaly_summary(an)}")
            for x in an[-3:]:
                lines.append(f"  - {detail_pl(x['detail'])}")
    if not total:
        lines.append("- brak wykrytych anomalii")
    lines += ["", "_Krążenie w strefie oczekiwania i odejścia na drugi krąg bywają skutkiem pogody lub zatłoczenia. "
                  "Szczegóły w zakładce Anomalie._", DISCLAIMER]
    return "\n".join(lines)


def advice_answer(minutes: int, airports) -> str:
    lines = [f"**Na co zwrócić uwagę** (okno: {window_label(minutes)})", ""]
    any_item = False
    for r in _pool(airports):
        a, an = r["airport"], recent_anomalies(r["airport"], minutes)
        tips = []
        if r["level"] == "high":
            tips.append("pogoda bardzo utrudnia: warto rozważyć plan awaryjny i wcześniejsze uprzedzenie pasażerów")
        elif r["level"] == "medium":
            tips.append("pogoda utrudnia: obserwować, rozważyć wzmocnienie obsługi naziemnej")
        if sum(1 for x in an if x["type"] == "holding") >= 2:
            tips.append("wiele krążeń w strefie oczekiwania: sprawdzić przepustowość i kolejkę do lądowania")
        if any(x["type"] == "go_around" for x in an):
            tips.append("były odejścia na drugi krąg: sprawdzić warunki podejścia")
        if any(x["type"] == "departure_drop" for x in an):
            tips.append("spadek liczby odlotów: sprawdzić, czy to opóźnienia, czy zwykła pora doby")
        if tips:
            any_item = True
            lines.append(f"- **{airport_label(a)}**: " + "; ".join(tips) + ".")
    if not any_item:
        lines.append("- Nic nie wymaga szczególnej uwagi: pogoda sprzyja i nie ma niepokojących anomalii.")
    lines += ["", "_To tylko sygnały z danych. Decyzje operacyjne (plan awaryjny, informowanie pasażerów) "
                  "podejmuje dyżurny._"]
    return "\n".join(lines)


def full_report(minutes: int, airports) -> str:
    rank = _pool(airports)
    lines = [f"**Raport sytuacyjny** (okno: {window_label(minutes)})", ""]
    total = 0
    for r in rank:
        a = r["airport"]
        st, tr, an = airport_status(a), risk_trend(a, minutes), recent_anomalies(a, minutes)
        total += len(an)
        w = st["weather"]
        line = (f"- **{airport_label(a)}**: szansa opóźnienia **{pct(r['delay_prob'])}** "
                f"(trend: {TREND.get(tr.get('direction'), 'brak danych')}), {level_name(r['level'])}")
        if w:
            line += f" (porywy {w['wind_gusts_10m']:.0f} km/h, opady {w['precipitation']:.1f} mm)"
        if an:
            line += f"; anomalie: {len(an)} ({_anomaly_summary(an)})"
        lines.append(line)
    hard = [r for r in rank if r["level"] != "low"]
    lines += ["", "**Na co zwrócić uwagę:**",
              f"- Najwyższa szansa opóźnienia: {airport_label(rank[0]['airport'])} ({pct(rank[0]['delay_prob'])}).",
              "- Trudna pogoda: " + (", ".join(airport_label(r["airport"]) for r in hard) if hard else "nigdzie") + ".",
              f"- Wykryte anomalie łącznie: {total}.", "", DISCLAIMER]
    return "\n".join(lines)


def flights_answer(minutes: int, airports) -> str:
    return ("Nie mam danych o pojedynczych rejsach ani prognozy na konkretne godziny. Widzę stan lotnisk teraz, "
            "trend z ostatnich godzin i ocenę modelu dla typowego odlotu.\n\n" + ranking_answer(minutes, airports))


def help_answer() -> str:
    return ("Mogę odpowiedzieć na pytania o:\n"
            "- **zagrożenie**: „Które lotnisko jest najbardziej zagrożone?”\n"
            "- **przyczyny**: „Dlaczego Chicago ma opóźnienia?”\n"
            "- **anomalie**: „Jakie anomalie wykryto?”\n"
            "- **pogodę**: „Jaka jest teraz pogoda?”\n"
            "- **trend**: „Czy szansa opóźnień rośnie?”\n"
            "- **porównanie**: „Porównaj Atlantę i Chicago”\n"
            "- **zalecenia**: „Na co zwrócić uwagę?”\n"
            "- **raport**: „Raport sytuacyjny”\n\n"
            "Zakres czasu ustawiasz w panelu bocznym albo w pytaniu („z ostatnich 30 min”).")


# ---------------------------------------------------------------- router
def intent(question: str, found: list[str]) -> str:
    ql = question.lower()
    has = lambda *words: any(re.search(w, ql) for w in words)           # noqa: E731
    if has(r"po\s*\d{1,2}[:.]?\d{0,2}\b", r"rejs", r"konkretn\w* lot", r"który lot", r"jutro", r"za \d+ godz"):
        return "flights"
    if len(found) >= 2 and has("porówn", "porown", "różni", "rozni", "lepsz", "gorsz", r"\bvs\b"):
        return "compare"
    if has("co robić", "co robic", "zalec", "rad[ay]", "polec", "powinien", "powinni", "plan awaryjn",
           "uruchomi", "przesun", "na co zwrócić", "na co zwrocic"):
        return "advice"
    if has("raport", "podsumow", "sytuacj", "przegląd", "przeglad"):
        return "report"
    if has("anomali", "krąż", "kraz", "krąg", "krag", "holding", "go.?around"):
        return "anomalies"
    if has("pogod", "wiatr", "porywy", "opad", "deszcz", "burz", "chmur", "temperatur"):
        return "weather"
    if has("trend", "zmienia", "rośn", "rosn", "spada", "wzrost", "spadek", "pogarsza", "poprawia"):
        return "trend"
    if has("dlaczego", "czemu", "powód", "powod", "przyczyn", "wyjaśnij", "wyjasnij"):
        return "why"
    if has("najbardziej", "ranking", "które lotnisko", "ktore lotnisko", "najgorz", "najwięcej", "najwiecej",
           "najbardziej zagroż", "zagrożon", "zagrozon"):
        return "ranking"
    return "status" if found else "help"


def answer(question: str, minutes: int = 120, airports=AIRPORTS) -> str:
    airports = tuple(airports) or AIRPORTS
    minutes = minutes_in(question, minutes)
    if not _pool(airports):
        return "Brak alertów w systemie. Sprawdź, czy działa strumień (`infra/stream.sh`)."
    found = [a for a in airports_in(question) if a in AIRPORTS]
    kind = intent(question, found)
    pool = [r["airport"] for r in _pool(airports)]
    codes = found or pool
    if kind == "flights":
        return flights_answer(minutes, airports)
    if kind == "compare":
        return compare_answer(found, minutes)
    if kind == "advice":
        return advice_answer(minutes, airports)
    if kind == "report":
        return full_report(minutes, airports)
    if kind == "anomalies":
        return anomalies_answer(codes, minutes)
    if kind == "weather":
        return weather_answer(codes)
    if kind == "trend":
        return trend_answer(codes, minutes)
    if kind == "ranking":
        return ranking_answer(minutes, airports)
    if kind in ("why", "status"):
        return why_answer(found or [pool[0]], minutes, airports)
    return help_answer() + "\n\n" + ranking_answer(minutes, airports)
