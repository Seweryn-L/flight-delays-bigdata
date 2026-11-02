"""agent.ask(question) -> str. Czyta wyniki modułów i nie podejmuje decyzji."""

from __future__ import annotations

import json
import os
import re
import urllib.request
from pathlib import Path

from agent import tools
from agent.tools import AIRPORTS, get_anomalies, get_risk, get_weather

ROOT = Path(__file__).resolve().parents[1]


def _load_dotenv() -> None:
    for path in (ROOT / ".env", Path.home() / "os-b" / ".env"):
        if not path.exists():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            text = line.strip()
            if not text or text.startswith("#") or "=" not in text:
                continue
            key, value = text.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def _minutes(question: str) -> int:
    match = re.search(r"(\d+)\s*min", question.lower())
    if match:
        return int(match.group(1))
    return 60


def _airports(question: str) -> list[str]:
    found = [code for code in AIRPORTS if code in question.upper()]
    if found and "raport" not in question.lower():
        return found
    if found:
        return found
    return list(AIRPORTS)


def _payload(question: str) -> list[dict]:
    minutes = _minutes(question)
    snapshot = []
    for airport in _airports(question):
        snapshot.append(
            {
                "airport": airport,
                "risk": get_risk(airport),
                "weather": get_weather(airport),
                "anomalies": get_anomalies(airport, minutes),
                "anomaly_window_minutes": minutes,
            }
        )
    return snapshot


def _fallback(question: str, snapshot: list[dict]) -> str:
    lines = [f"Pytanie: {question}", ""]
    for item in snapshot:
        airport = item["airport"]
        risk = item["risk"]
        weather = item["weather"]
        anomalies = item["anomalies"]
        if risk:
            extra = ""
            if risk.get("delay_prob") is not None:
                extra = f" Model B: prawdopodobieństwo opóźnienia odlotu >15 min {float(risk['delay_prob']):.0%}."
            lines.append(
                f"{airport}: ryzyko {risk.get('risk')} (poziom {risk.get('level')}). "
                f"Powód z tematu alerts: {risk.get('reason')}.{extra} {_age(risk)}"
            )
        else:
            lines.append(f"{airport}: w temacie alerts nie ma wiadomości.")
        if weather:
            lines.append(
                f"Pogoda {airport} z weather.current: temperatura {weather.get('temperature_2m')} °C, "
                f"wiatr {weather.get('wind_speed_10m')} km/h, porywy {weather.get('wind_gusts_10m')} km/h, "
                f"opady {weather.get('precipitation')} mm, zachmurzenie {weather.get('cloud_cover')}%."
            )
        else:
            lines.append(f"{airport}: w temacie weather.current nie ma wiadomości.")
        if anomalies:
            described = ", ".join(
                f"{row.get('type')} ({row.get('detail')})" for row in anomalies
            )
            lines.append(
                f"Anomalie {airport} z ostatnich {item['anomaly_window_minutes']} min: {described}."
            )
        else:
            lines.append(
                f"{airport}: brak anomalii w oknie {item['anomaly_window_minutes']} min."
            )
        lines.append("")
    lines.append(
        "Odpowiedź pochodzi tylko z tematów alerts, anomalies i weather.current. Decyzję podejmuje dyżurny."
    )
    return "\n".join(lines).strip()


def _age(row: dict) -> str:
    minutes = max(0, (tools.now([row]) - int(row.get("ts") or 0)) // 60)
    if minutes > 30:
        return f"Uwaga: ostatni alert jest sprzed {minutes} min, dane mogą być nieaktualne."
    return f"Alert sprzed {minutes} min."


def _llm(question: str, snapshot: list[dict]) -> str | None:
    key = os.environ.get("LLM_API_KEY", "").strip()
    if not key:
        return None
    base = os.environ.get("LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
    model = os.environ.get("LLM_MODEL", "gpt-4o-mini")
    body = {
        "model": model,
        "temperature": 0,
        "messages": [
            {
                "role": "system",
                "content": (
                    "Jesteś asystentem dyżurnego operacji lotniska. Odpowiadasz po polsku. "
                    "Wolno Ci użyć wyłącznie JSON-a z narzędzi get_risk, get_weather i get_anomalies. "
                    "Nie dopowiadaj pogody ani przyczyn spoza tego JSON-a. Nie podejmuj decyzji operacyjnej. "
                    "Na końcu napisz, że decyzję podejmuje człowiek."
                ),
            },
            {
                "role": "user",
                "content": json.dumps({"question": question, "tools": snapshot}, ensure_ascii=False),
            },
        ],
    }
    request = urllib.request.Request(
        f"{base}/chat/completions",
        data=json.dumps(body).encode("utf-8"),
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        payload = json.loads(response.read().decode("utf-8"))
    return payload["choices"][0]["message"]["content"].strip()


def ask(question: str) -> str:
    _load_dotenv()
    snapshot = _payload(question)
    try:
        text = _llm(question, snapshot)
    except Exception as exc:  # brak sieci, zly klucz, limit: odpowiedz bez modelu zamiast bledu
        note = f"\n\n(Model językowy niedostępny: {type(exc).__name__}. Odpowiedź złożona wprost z tematów.)"
        return _fallback(question, snapshot) + note
    if text:
        return text
    return _fallback(question, snapshot)


REPORT_QUESTION = "Poranny raport sytuacyjny dla wszystkich lotnisk z ostatnich 720 min"


def report() -> str:
    """poranny raport: lotniska od najwyzszego ryzyka, anomalie z nocy (12 h), pogoda.
    z kluczem LLM_API_KEY pisze go model jezykowy na tych samych danych."""
    _load_dotenv()
    snapshot = sorted(_payload(REPORT_QUESTION), key=lambda item: -float((item["risk"] or {}).get("risk") or 0))
    try:
        text = _llm(REPORT_QUESTION + ". Najpierw lotniska z najwyższym ryzykiem, potem anomalie.", snapshot)
    except Exception:
        text = None
    if text:
        return text
    lines = ["Raport sytuacyjny (ostatnie 12 h)", ""]
    for item in snapshot:
        risk, anomalies = item["risk"], item["anomalies"]
        if risk:
            head = f"{item['airport']}: ryzyko {risk.get('level')} ({risk.get('risk')}), powód: {risk.get('reason')}"
        else:
            head = f"{item['airport']}: brak alertów"
        counts: dict[str, int] = {}
        for row in anomalies:
            counts[row.get("type")] = counts.get(row.get("type"), 0) + 1
        described = ", ".join(f"{k} x{v}" for k, v in sorted(counts.items())) or "brak"
        lines.append(f"- {head}; anomalie: {described}")
        weather = item["weather"]
        if weather:
            lines.append(f"  pogoda: porywy {weather.get('wind_gusts_10m')} km/h, opady {weather.get('precipitation')} mm, "
                         f"zachmurzenie {weather.get('cloud_cover')}%")
    lines += ["", "Raport pochodzi tylko z tematów alerts, anomalies i weather.current. Decyzję podejmuje dyżurny."]
    return "\n".join(lines)


def main() -> None:
    import sys

    if sys.argv[1:] == ["--raport"]:
        print(report())
        return
    question = " ".join(sys.argv[1:]).strip() or "Dlaczego ATL ma dziś opóźnienia?"
    print(ask(question))


if __name__ == "__main__":
    main()
