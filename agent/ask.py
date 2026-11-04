"""agent.ask(question) -> str. Asystent dyzurnego: czyta wyniki systemu, doradza, nie decyduje.

Z LLM_API_KEY (dowolne API zgodne z OpenAI) model sam wybiera narzedzia z agent/tools.py
i odpowiada po polsku. Bez klucza dziala regulowy raport z tych samych narzedzi.
"""
from __future__ import annotations

import json
import os
import re
import urllib.request

from agent.tools import (AIRPORTS, airport_status, call, openai_specs, ranking,
                         recent_anomalies, risk_trend)

SYSTEM = (
    "Jestes asystentem dyzurnego centrum operacyjnego lotniska. Odpowiadasz po polsku, krotko (max 8 zdan). "
    "Dane bierzesz WYLACZNIE z narzedzi; jesli narzedzie nic nie zwraca, napisz, ze danych brak. "
    "delay_prob to prawdopodobienstwo, ze typowy odlot z lotniska spozni sie o ponad 15 min (model z historii 2015, "
    "slaby sygnal, AUC ok. 0,63), a risk to prosty wskaznik pogodowy 0-1. Podaj liczby, przyczyne (pogoda/anomalie) "
    "i trend. Mozesz zasugerowac, na co zwrocic uwage, ale decyzje podejmuje czlowiek."
)


def _minutes(q: str) -> int:
    m = re.search(r"(\d+)\s*(min|godz|h)", q.lower())
    if not m:
        return 120
    return int(m.group(1)) * (1 if m.group(2) == "min" else 60)


def _pct(x) -> str:
    return "brak" if x is None else f"{x * 100:.0f}%"


def _report(question: str) -> str:
    """Odpowiedz bez LLM: ranking + szczegoly dla pytanych lotnisk (domyslnie najgorszego)."""
    rank = ranking()
    if not rank:
        return "Brak alertow w systemie. Sprawdz, czy dziala strumien (streaming/risk.py)."
    chosen = [a for a in AIRPORTS if a in question.upper()] or [rank[0]["airport"]]
    minutes = _minutes(question)
    lines = ["Ranking zagrozenia: " + ", ".join(f"{r['airport']} {_pct(r['delay_prob'])}" for r in rank) + "."]
    for a in chosen:
        st, tr, an = airport_status(a), risk_trend(a, minutes), recent_anomalies(a, minutes)
        al, w = st["alert"], st["weather"]
        if not al:
            lines.append(f"{a}: brak alertow.")
            continue
        s = (f"{a}: szansa opoznienia {_pct(al.get('delay_prob'))}, "
             f"ryzyko pogodowe {al['risk']} ({al['level']}, {al['reason']})")
        if tr.get("direction"):
            s += f", trend {tr['direction']}"
        lines.append(s + ".")
        if w:
            lines.append(f"  Pogoda: porywy {w.get('wind_gusts_10m')} km/h, opady {w.get('precipitation')} mm, "
                         f"zachmurzenie {w.get('cloud_cover')}%.")
        found = "; ".join(f"{x['type']} - {x['detail']}" for x in an) if an else "brak"
        lines.append(f"  Anomalie ({minutes} min): {found}.")
    lines.append("To podpowiedz z danych, decyzje podejmuje dyzurny.")
    return "\n".join(lines)


def _chat(messages: list[dict], tools: list[dict]) -> dict:
    base = os.environ.get("LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
    body = {"model": os.environ.get("LLM_MODEL", "gpt-4o-mini"), "temperature": 0,
            "messages": messages, "tools": tools}
    req = urllib.request.Request(
        f"{base}/chat/completions", data=json.dumps(body).encode(), method="POST",
        headers={"Authorization": f"Bearer {os.environ['LLM_API_KEY']}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())["choices"][0]["message"]


def _llm(question: str) -> str:
    messages = [{"role": "system", "content": SYSTEM}, {"role": "user", "content": question}]
    for _ in range(6):                                   # petla narzedzi: max 6 krokow
        msg = _chat(messages, openai_specs())
        messages.append(msg)
        if not msg.get("tool_calls"):
            return (msg.get("content") or "").strip()
        for tc in msg["tool_calls"]:
            try:
                result = call(tc["function"]["name"], json.loads(tc["function"]["arguments"] or "{}"))
            except Exception as e:                       # zly argument od modelu nie przerywa rozmowy
                result = {"error": str(e)}
            messages.append({"role": "tool", "tool_call_id": tc["id"],
                             "content": json.dumps(result, ensure_ascii=False)})
    return _report(question)


def report() -> str:
    """Poranny raport sytuacyjny: te same narzedzia, stale pytanie."""
    return ask("Przygotuj krotki raport sytuacyjny dla wszystkich lotnisk: ranking, anomalie z ostatnich 2 godzin, co obserwowac.")


def ask(question: str) -> str:
    if os.environ.get("LLM_API_KEY", "").strip():
        try:
            return _llm(question)
        except Exception as e:
            return _report(question) + f"\n(LLM niedostepny: {e})"
    return _report(question)


def main() -> None:
    import sys
    args = sys.argv[1:]
    print(report() if args == ["--raport"] else ask(" ".join(args).strip() or "Co jest dzis zagrozone?"))


if __name__ == "__main__":
    main()
