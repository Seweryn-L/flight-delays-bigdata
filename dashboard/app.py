"""Dashboard: 4 wizualizacje + pytanie do agenta.  streamlit run dashboard/app.py"""
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from agent.ask import ask  # noqa: E402
from common.data import AIRPORTS, demo_mode, read_topic  # noqa: E402

st.set_page_config(page_title="Ostrzeganie o zakloceniach lotow", layout="wide")


@st.cache_data(ttl=20)
def load():
    return (pd.DataFrame(read_topic("alerts", 400)), pd.DataFrame(read_topic("anomalies", 400)),
            pd.DataFrame(read_topic("weather.current", 400)))


alerts, anomalies, weather = load()
st.title("Ostrzeganie o zakloceniach lotow przez pogode")
if demo_mode():
    st.warning("Tryb demo: dane z data/fixtures (brak KAFKA_BOOTSTRAP).")
if alerts.empty:
    st.info("Brak alertow. Uruchom strumien (streaming/risk.py) albo dane demo: python -m common.demo_data")
    st.stop()

alerts["time"] = pd.to_datetime(alerts["ts"], unit="s")
if "delay_prob" not in alerts:
    alerts["delay_prob"] = None
last = alerts.sort_values("ts").groupby("airport").tail(1).set_index("airport")
st.caption("Ostatni alert: " + datetime.fromtimestamp(int(alerts["ts"].max())).strftime("%Y-%m-%d %H:%M:%S"))

# 1. TABELA: stan lotnisk teraz
st.subheader("1. Stan lotnisk teraz")
table = last.reindex([a for a in AIRPORTS if a in last.index])[["delay_prob", "risk", "level", "reason", "aircraft"]]
if not weather.empty:
    wx = weather.sort_values("ts").groupby("airport").tail(1).set_index("airport")
    table = table.join(wx[["wind_gusts_10m", "precipitation"]])
table = table.sort_values("delay_prob" if table["delay_prob"].notna().any() else "risk", ascending=False)
table = table.rename(columns={"delay_prob": "szansa opoznienia", "risk": "ryzyko pogodowe", "level": "poziom",
                              "reason": "glowna przyczyna", "aircraft": "samoloty",
                              "wind_gusts_10m": "porywy km/h", "precipitation": "opady mm"})
table.index.name = "lotnisko"
fmt = {"szansa opoznienia": "{:.0%}", "ryzyko pogodowe": "{:.2f}", "samoloty": "{:.0f}",
       "porywy km/h": "{:.0f}", "opady mm": "{:.1f}"}
st.dataframe(table.style.format({k: v for k, v in fmt.items() if k in table.columns}, na_rep="-"),
             width="stretch")

left, right = st.columns(2)
with left:  # 2. WYKRES: predykcja w czasie
    st.subheader("2. Szansa opoznienia w czasie (model)")
    st.line_chart(alerts.pivot_table(index="time", columns="airport", values="delay_prob", aggfunc="last"))
with right:  # 3. WYKRES: anomalie
    st.subheader("3. Wykryte anomalie")
    if anomalies.empty:
        st.write("Brak anomalii.")
    else:
        st.bar_chart(anomalies.groupby(["airport", "type"]).size().unstack(fill_value=0))

# 4. WYKRES: model kontra prosty wskaznik pogodowy dla wybranego lotniska
st.subheader("4. Model i wskaznik pogodowy na jednym lotnisku")
sel = st.selectbox("Lotnisko", list(AIRPORTS), index=list(AIRPORTS).index(table.index[0]) if len(table) else 0)
one = alerts[alerts["airport"] == sel].set_index("time")[["delay_prob", "risk"]]
st.line_chart(one.rename(columns={"delay_prob": "szansa opoznienia (model)", "risk": "ryzyko pogodowe (reguly)"}))

st.divider()
st.subheader("Zapytaj asystenta")
q = st.text_input("Pytanie", placeholder="Dlaczego ORD ma dzis opoznienia?")
if q:
    with st.spinner("Asystent czyta dane..."):
        st.text(ask(q))
st.caption("Asystent tylko czyta dane i doradza. Decyzje podejmuje czlowiek.")
