"""Dashboard: sidebar + 4 zakladki, razem 4 wizualizacje i asystent.  streamlit run dashboard/app.py"""
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from agent.ask import ask, report  # noqa: E402
from common.data import AIRPORTS, demo_mode, read_topic  # noqa: E402

st.set_page_config(page_title="Ostrzeganie o zakloceniach lotow", layout="wide")


@st.cache_data(ttl=20)
def load():
    return (pd.DataFrame(read_topic("alerts", 400)), pd.DataFrame(read_topic("anomalies", 400)),
            pd.DataFrame(read_topic("weather.current", 400)))


alerts, anomalies, weather = load()

# ---------------------------------------------------------------- sidebar
with st.sidebar:
    st.header("Ustawienia")
    hours = st.select_slider("Okno czasu", options=[1, 3, 6, 12, 24], value=6, format_func=lambda h: f"{h} h")
    chosen = st.multiselect("Lotniska", list(AIRPORTS), default=list(AIRPORTS))
    if st.button("Odswiez dane"):
        st.cache_data.clear()
        st.rerun()
    st.divider()
    st.caption("Zrodlo: " + ("dane demo (data/fixtures)" if demo_mode() else "PostgreSQL / Kafka"))
    if not alerts.empty:
        age = int(time.time()) - int(alerts["ts"].max())
        st.caption(f"Ostatni alert: {datetime.fromtimestamp(int(alerts['ts'].max()), timezone.utc):%H:%M:%S} UTC")
        if not demo_mode() and age > 900:
            st.warning(f"Alerty sa starsze niz {age // 60} min. Czy dziala strumien?")
    st.caption("Czasy na wykresach w UTC.")
    st.caption("delay_prob to slaby sygnal (AUC 0,63), patrz docs/MODEL.md.")

st.title("Ostrzeganie o zakloceniach lotow przez pogode")
if alerts.empty:
    st.info("Brak alertow. Uruchom strumien (infra/stream.sh) albo dane demo: python -m common.demo_data")
    st.stop()
if not chosen:
    st.info("Wybierz co najmniej jedno lotnisko w panelu bocznym.")
    st.stop()

alerts["time"] = pd.to_datetime(alerts["ts"], unit="s")
if "delay_prob" not in alerts:
    alerts["delay_prob"] = None
cutoff = int(alerts["ts"].max()) - hours * 3600
view = alerts[(alerts["ts"] >= cutoff) & alerts["airport"].isin(chosen)]
an_view = anomalies[(anomalies["ts"] >= cutoff) & anomalies["airport"].isin(chosen)] if not anomalies.empty \
    else anomalies

tab_over, tab_an, tab_one, tab_ask = st.tabs(["Przeglad", "Anomalie", "Lotnisko", "Asystent"])

# ---------------------------------------------------------------- 1. przeglad: tabela + wykres modelu
with tab_over:
    st.subheader("1. Stan lotnisk teraz")
    last = alerts.sort_values("ts").groupby("airport").tail(1).set_index("airport")
    table = last.reindex([a for a in chosen if a in last.index])[["delay_prob", "risk", "level", "reason", "aircraft"]]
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

    st.subheader("2. Szansa opoznienia w czasie (model)")
    st.line_chart(view.pivot_table(index="time", columns="airport", values="delay_prob", aggfunc="last"))

# ---------------------------------------------------------------- 3. anomalie
with tab_an:
    st.subheader("3. Wykryte anomalie")
    if an_view.empty:
        st.write(f"Brak anomalii w ostatnich {hours} h.")
    else:
        st.bar_chart(an_view.groupby(["airport", "type"]).size().unstack(fill_value=0))
        with st.expander("Szczegoly ostatnich anomalii"):
            det = an_view.sort_values("ts", ascending=False).head(30).copy()
            det["czas UTC"] = pd.to_datetime(det["ts"], unit="s").dt.strftime("%H:%M")
            st.dataframe(det[["czas UTC", "airport", "type", "detail"]], hide_index=True, width="stretch")

# ---------------------------------------------------------------- 4. jedno lotnisko
with tab_one:
    sel = st.selectbox("Lotnisko", chosen)
    st.subheader(f"4. Model i wskaznik pogodowy: {sel}")
    one = view[view["airport"] == sel].set_index("time")[["delay_prob", "risk"]]
    st.line_chart(one.rename(columns={"delay_prob": "szansa opoznienia (model)", "risk": "ryzyko pogodowe (reguly)"}))
    if not weather.empty and sel in set(weather["airport"]):
        w = weather[weather["airport"] == sel].sort_values("ts").iloc[-1]
        c1, c2, c3 = st.columns(3)
        c1.metric("Porywy", f"{w['wind_gusts_10m']:.0f} km/h")
        c2.metric("Opady", f"{w['precipitation']:.1f} mm")
        c3.metric("Zachmurzenie", f"{w['cloud_cover']:.0f}%")

# ---------------------------------------------------------------- asystent
with tab_ask:
    st.subheader("Zapytaj asystenta")
    q = st.text_input("Pytanie", placeholder="Dlaczego ORD ma dzis opoznienia?")
    if st.button("Raport sytuacyjny"):
        with st.spinner("Asystent czyta dane..."):
            st.text(report())
    if q:
        with st.spinner("Asystent czyta dane..."):
            st.text(ask(q))
    st.caption("Asystent tylko czyta dane i doradza. Decyzje podejmuje czlowiek.")
