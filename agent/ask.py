"""agent.ask(question) -> str (markdown). Asystent dyżurnego: czyta wyniki systemu, doradza, nie decyduje.

Z LLM_API_KEY (dowolne API zgodne z OpenAI) model sam wybiera narzędzia z agent/tools.py i odpowiada
po polsku. Bez klucza działa rozpoznawanie pytań z agent/fallback.py na tych samych narzędziach.
Okno czasu (minutes) i wybrane lotniska podaje dashboard; w obu trybach wpływają na odpowiedź.
"""
from __future__ import annotations

import json
import os
import urllib.request

from agent import fallback
from agent.tools import AIRPORTS, call, openai_specs

SYSTEM = (
    "Jesteś asystentem dyżurnego centrum operacyjnego lotniska. Odpowiadasz po polsku, z polskimi znakami, "
    "zwięźle (maks. 8 zdań), w markdown (pogrubienia dla lotnisk i liczb, krótkie listy). "
    "Dane bierzesz WYŁĄCZNIE z narzędzi; jeśli narzędzie nic nie zwraca, napisz, że danych brak. "
    "delay_prob to prawdopodobieństwo, że typowy odlot z lotniska spóźni się o ponad 15 min "
    "(model z historii 2015, słaby sygnał, AUC ok. 0,63), a risk to prosty wskaźnik pogodowy 0-1 "
    "(porywy wiatru 50%, opady 30%, zachmurzenie 20%). "
    "Lotniska nazywaj pełnymi nazwami z kodem w nawiasie, np. Chicago O'Hare (ORD). "
    "Typy anomalii: holding = krążenie w strefie oczekiwania, go_around = odejście na drugi krąg, "
    "departure_drop = spadek liczby odlotów. Podaj liczby, przyczynę (pogoda/anomalie) i trend. "
    "Nie masz danych o pojedynczych rejsach ani prognozy na kolejne godziny, więc o to nie zgaduj: powiedz, czego nie wiesz. "
    "Jeśli alert_age_min > 15, zaznacz, że dane są nieświeże. "
    "Możesz zasugerować, na co zwrócić uwagę, ale decyzje podejmuje człowiek."
)


def _chat(messages: list[dict], tools: list[dict]) -> dict:
    base = os.environ.get("LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
    body = {"model": os.environ.get("LLM_MODEL", "gpt-4o-mini"), "temperature": 0,
            "messages": messages, "tools": tools}
    req = urllib.request.Request(
        f"{base}/chat/completions", data=json.dumps(body).encode(), method="POST",
        headers={"Authorization": f"Bearer {os.environ['LLM_API_KEY']}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())["choices"][0]["message"]


def _llm(question: str, history: list[dict], minutes: int, airports: tuple) -> str:
    context = (f"Kontekst z panelu użytkownika: okno analizy {fallback.window_label(minutes)} ({minutes} min), "
               f"wybrane lotniska: {', '.join(airports)}. Używaj minutes={minutes} w narzędziach, "
               "chyba że użytkownik poda inne okno, i nie omawiaj lotnisk spoza wyboru, chyba że o nie zapyta.")
    messages = [{"role": "system", "content": SYSTEM + " " + context},
                *history[-6:], {"role": "user", "content": question}]
    for _ in range(6):                                   # pętla narzędzi: maks. 6 kroków
        msg = _chat(messages, openai_specs())
        messages.append(msg)
        if not msg.get("tool_calls"):
            return (msg.get("content") or "").strip()
        for tc in msg["tool_calls"]:
            name = tc["function"]["name"]
            try:
                args = json.loads(tc["function"]["arguments"] or "{}")
                if name in ("risk_trend", "recent_anomalies"):
                    args.setdefault("minutes", minutes)
                result = call(name, args)
                if name == "ranking":
                    result = [r for r in result if r["airport"] in airports]
            except Exception as e:                       # zły argument od modelu nie przerywa rozmowy
                result = {"error": str(e)}
            messages.append({"role": "tool", "tool_call_id": tc["id"],
                             "content": json.dumps(result, ensure_ascii=False)})
    return fallback.answer(question, minutes, airports)


def ask(question: str, history: list[dict] | None = None, minutes: int = 120, airports=AIRPORTS) -> str:
    """history: poprzednie wiadomości [{"role": "user"|"assistant", "content": ...}] dla pytań uzupełniających.
    minutes: okno analizy (z panelu bocznego dashboardu), airports: wybrane lotniska."""
    airports = tuple(airports) or AIRPORTS
    if os.environ.get("LLM_API_KEY", "").strip():
        try:
            return _llm(question, history or [], fallback.minutes_in(question, minutes), airports)
        except Exception as e:
            return fallback.answer(question, minutes, airports) + f"\n\n_(LLM niedostępny: {e})_"
    return fallback.answer(question, minutes, airports)


def report(minutes: int = 120, airports=AIRPORTS) -> str:
    """Raport sytuacyjny: LLM z narzędziami albo gotowy raport z danych."""
    airports = tuple(airports) or AIRPORTS
    if os.environ.get("LLM_API_KEY", "").strip():
        return ask("Przygotuj krótki raport sytuacyjny dla wybranych lotnisk: ranking, anomalie z wybranego okna, "
                   "na co zwrócić uwagę.", None, minutes, airports)
    return fallback.full_report(minutes, airports)


def main() -> None:
    import argparse
    ap = argparse.ArgumentParser(description="Asystent dyżurnego")
    ap.add_argument("question", nargs="*")
    ap.add_argument("--raport", action="store_true", help="raport sytuacyjny")
    ap.add_argument("--minutes", type=int, default=120, help="okno analizy w minutach")
    a = ap.parse_args()
    if a.raport:
        print(report(a.minutes))
    else:
        print(ask(" ".join(a.question).strip() or "Co jest dziś zagrożone?", minutes=a.minutes))


if __name__ == "__main__":
    main()
