"""Dashboard: panel boczny + 4 zakładki, razem 4 wizualizacje i asystent.  streamlit run dashboard/app.py"""
import sys
import time
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from agent.ask import ask, report  # noqa: E402
from common.data import AIRPORTS, demo_mode, read_topic  # noqa: E402
from common.text import airport_label, anomaly_name, detail_pl, level_name, reason_name  # noqa: E402

st.set_page_config(page_title="Ostrzeganie o zakłóceniach lotów", layout="wide")

TZ = "Europe/Warsaw"


def local_time(ts):
    """Sekundy unixowe (liczba albo kolumna) -> czas warszawski bez strefy (do wykresów i podpisów)."""
    t = pd.to_datetime(ts, unit="s", utc=True)
    return t.dt.tz_convert(TZ).dt.tz_localize(None) if hasattr(t, "dt") else t.tz_convert(TZ).tz_localize(None)


st.markdown(
    """
    <style>
      .block-container {padding-top: 2.2rem; max-width: 1200px;}
      h1 {font-weight: 650; letter-spacing: -0.02em; font-size: 1.9rem !important;}
      h2, h3 {font-weight: 600; letter-spacing: -0.01em;}
      [data-testid="stSidebar"] {border-right: 1px solid #e7e5e4;}
      [data-testid="stMetricValue"] {font-size: 1.5rem;}
      .stTabs [data-baseweb="tab-list"] {gap: 1.4rem;}
      #MainMenu, footer {visibility: hidden;}
    </style>
    """,
    unsafe_allow_html=True,
)

# jeden motyw: odcienie pomarańczowego + ciepła szarość
ACCENTS = ["#9a3412", "#ea580c", "#f97316", "#fb923c", "#fdba74"]
DASHES = [[1, 0], [6, 3], [1, 0], [6, 3], [2, 2]]
LEVEL_STYLE = {"Pogoda sprzyja": "background-color:#fff7ed;color:#78716c",
               "Pogoda utrudnia": "background-color:#fed7aa;color:#9a3412",
               "Pogoda bardzo utrudnia": "background-color:#9a3412;color:#ffffff"}


@st.cache_data(ttl=20)
def load():
    return (pd.DataFrame(read_topic("alerts", 400)), pd.DataFrame(read_topic("anomalies", 400)),
            pd.DataFrame(read_topic("weather.current", 400)))


def line_chart(df: pd.DataFrame, color_title: str = "", percent: bool = True, height: int = 300):
    """df: kolumny time, series, value (0-1)."""
    series = sorted(df["series"].unique())
    colors = ["#a8a29e", "#ea580c"] if len(series) == 2 else ACCENTS[: len(series)]
    dashes = [[1, 0]] * 2 if len(series) == 2 else DASHES[: len(series)]
    return (
        alt.Chart(df).mark_line(strokeWidth=2, interpolate="monotone")
        .encode(
            x=alt.X("time:T", title=None, axis=alt.Axis(format="%H:%M", grid=False)),
            y=alt.Y("value:Q", title=None, axis=alt.Axis(format="%" if percent else ".2f", tickCount=5),
                    scale=alt.Scale(domainMin=0)),
            color=alt.Color("series:N", title=color_title or None,
                            scale=alt.Scale(domain=series, range=colors),
                            legend=alt.Legend(orient="bottom", labelLimit=320)),
            strokeDash=alt.StrokeDash("series:N", scale=alt.Scale(domain=series, range=dashes), legend=None),
            tooltip=[alt.Tooltip("time:T", format="%H:%M", title="Czas"),
                     alt.Tooltip("series:N", title="Seria"),
                     alt.Tooltip("value:Q", format=".0%" if percent else ".2f", title="Wartość")],
        )
        .properties(height=height).configure_view(strokeWidth=0)
        .configure_axis(labelColor="#57534e", domainColor="#e7e5e4", tickColor="#e7e5e4")
    )


alerts, anomalies, weather = load()

# ---------------------------------------------------------------- panel boczny
with st.sidebar:
    st.subheader("Ustawienia")
    hours = st.select_slider("Okno czasu", options=[1, 3, 6, 12, 24], value=6, format_func=lambda h: f"{h} h")
    chosen = st.multiselect("Lotniska", list(AIRPORTS), default=list(AIRPORTS), format_func=airport_label)
    if st.button("Odśwież dane", width="stretch"):
        st.cache_data.clear()
        st.rerun()
    st.divider()
    st.caption("Źródło: " + ("dane demonstracyjne" if demo_mode() else "PostgreSQL / Kafka"))
    if not alerts.empty:
        last_ts = int(alerts["ts"].max())
        st.caption(f"Ostatni alert: {local_time(last_ts):%H:%M:%S}")
        if not demo_mode() and int(time.time()) - last_ts > 900:
            st.warning(f"Alerty są starsze niż {(int(time.time()) - last_ts) // 60} min. Czy działa strumień?")
    st.caption("Wszystkie godziny w czasie warszawskim.")

st.title("Ostrzeganie o zakłóceniach lotów przez pogodę")
if alerts.empty:
    st.info("Brak alertów. Uruchom strumień (infra/stream.sh) albo dane demo: python -m common.demo_data")
    st.stop()
if not chosen:
    st.info("Wybierz co najmniej jedno lotnisko w panelu bocznym.")
    st.stop()

alerts["time"] = local_time(alerts["ts"])
if "delay_prob" not in alerts:
    alerts["delay_prob"] = None
cutoff = int(alerts["ts"].max()) - hours * 3600
view = alerts[(alerts["ts"] >= cutoff) & alerts["airport"].isin(chosen)].copy()
view["lotnisko"] = view["airport"].map(airport_label)
an_view = (anomalies[(anomalies["ts"] >= cutoff) & anomalies["airport"].isin(chosen)].copy()
           if not anomalies.empty else anomalies)

tab_over, tab_an, tab_one, tab_ask = st.tabs(["Przegląd", "Anomalie", "Lotnisko", "Asystent"])

# ---------------------------------------------------------------- 1 + 2: przegląd
with tab_over:
    st.subheader("1. Stan lotnisk teraz")
    last = alerts.sort_values("ts").groupby("airport").tail(1).set_index("airport")
    table = last.reindex([a for a in chosen if a in last.index])[["delay_prob", "risk", "level", "reason", "aircraft"]]
    if not weather.empty:
        wx = weather.sort_values("ts").groupby("airport").tail(1).set_index("airport")
        table = table.join(wx[["wind_gusts_10m", "precipitation"]])
    table = table.sort_values("delay_prob" if table["delay_prob"].notna().any() else "risk", ascending=False)
    table.index = [airport_label(a) for a in table.index]
    table["level"] = table["level"].map(level_name).str.capitalize()
    table["reason"] = table["reason"].map(reason_name).str.capitalize()
    table = table.rename(columns={
        "delay_prob": "Szansa opóźnienia odlotu", "risk": "Wpływ pogody", "level": "Ocena pogody",
        "reason": "Główny czynnik", "aircraft": "Samoloty w pobliżu",
        "wind_gusts_10m": "Porywy wiatru", "precipitation": "Opady"})
    table.index.name = "Lotnisko"
    cfg = {
        "Szansa opóźnienia odlotu": st.column_config.ProgressColumn(
            format="percent", min_value=0, max_value=1,
            help="Prawdopodobieństwo, że odlot z tego lotniska opóźni się o ponad 15 minut. "
                 "Wynik modelu uczonego na danych z 2015 r., traktuj go orientacyjnie."),
        "Wpływ pogody": st.column_config.NumberColumn(
            format="percent", help="Prosty wskaźnik z porywów wiatru, opadów i zachmurzenia: "
                                   "0% = pogoda bez znaczenia, 100% = bardzo trudne warunki."),
        "Ocena pogody": st.column_config.TextColumn(
            help="Opis wpływu pogody: poniżej 33% pogoda sprzyja, 33-66% utrudnia, od 66% bardzo utrudnia."),
        "Główny czynnik": st.column_config.TextColumn(help="Składnik pogody, który najbardziej podnosi wskaźnik."),
        "Samoloty w pobliżu": st.column_config.NumberColumn(
            format="%d", help="Liczba różnych samolotów widzianych w okolicy lotniska w ostatnich 5 minutach."),
        "Porywy wiatru": st.column_config.NumberColumn(format="%.0f km/h"),
        "Opady": st.column_config.NumberColumn(format="%.1f mm"),
    }
    styled = table.style.map(lambda v: LEVEL_STYLE.get(v, ""), subset=["Ocena pogody"])
    st.dataframe(styled, column_config={k: v for k, v in cfg.items() if k in table.columns}, width="stretch")
    st.caption("Najedź na nazwę kolumny, żeby zobaczyć jej opis. Wpływ pogody: poniżej 33% pogoda sprzyja, "
               "33–66% utrudnia, od 66% bardzo utrudnia.")

    st.subheader("2. Szansa opóźnienia w czasie")
    st.caption("Prawdopodobieństwo, że typowy odlot spóźni się o ponad 15 minut (model uczony na danych z 2015 r.).")
    st.altair_chart(line_chart(view.rename(columns={"lotnisko": "series", "delay_prob": "value"})
                               [["time", "series", "value"]].dropna(), "Lotnisko"), width="stretch")

# ---------------------------------------------------------------- 3: anomalie
with tab_an:
    st.subheader("3. Wykryte anomalie")
    if an_view.empty:
        st.write(f"Brak anomalii w ostatnich {hours} h.")
    else:
        counts = (an_view.assign(Lotnisko=an_view["airport"].map(airport_label),
                                 Typ=an_view["type"].map(anomaly_name))
                  .groupby(["Lotnisko", "Typ"]).size().reset_index(name="Liczba"))
        bars = (alt.Chart(counts).mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
                .encode(x=alt.X("Lotnisko:N", title=None, axis=alt.Axis(labelAngle=0, labelLimit=170)),
                        y=alt.Y("Liczba:Q", title=None, axis=alt.Axis(tickMinStep=1)),
                        color=alt.Color("Typ:N", title=None, legend=alt.Legend(orient="bottom"),
                                        scale=alt.Scale(range=["#9a3412", "#fb923c", "#d6d3d1"])),
                        tooltip=["Lotnisko", "Typ", "Liczba"])
                .properties(height=300).configure_view(strokeWidth=0)
                .configure_axis(labelColor="#57534e", domainColor="#e7e5e4", tickColor="#e7e5e4", grid=False))
        st.altair_chart(bars, width="stretch")
        with st.expander("Szczegóły ostatnich anomalii"):
            det = an_view.sort_values("ts", ascending=False).head(30)
            st.dataframe(pd.DataFrame({
                "Czas": local_time(det["ts"]).dt.strftime("%H:%M"),
                "Lotnisko": det["airport"].map(airport_label),
                "Typ": det["type"].map(anomaly_name),
                "Opis": det["detail"].map(detail_pl)}), hide_index=True, width="stretch")

# ---------------------------------------------------------------- 4: jedno lotnisko
with tab_one:
    sel = st.selectbox("Lotnisko", chosen, format_func=airport_label)
    st.subheader(f"4. Model i wskaźnik pogodowy: {airport_label(sel)}")
    one = view[view["airport"] == sel][["time", "delay_prob", "risk"]].melt("time", var_name="series")
    one["series"] = one["series"].map({"delay_prob": "Szansa opóźnienia (model)",
                                       "risk": "Wpływ pogody (prosty wskaźnik)"})
    st.altair_chart(line_chart(one.dropna(), height=300), width="stretch")
    if not weather.empty and sel in set(weather["airport"]):
        w = weather[weather["airport"] == sel].sort_values("ts").iloc[-1]
        c1, c2, c3 = st.columns(3)
        c1.metric("Porywy wiatru", f"{w['wind_gusts_10m']:.0f} km/h")
        c2.metric("Opady", f"{w['precipitation']:.1f} mm")
        c3.metric("Zachmurzenie", f"{w['cloud_cover']:.0f}%")

# ---------------------------------------------------------------- asystent (panel na stronie)
if "chat" not in st.session_state:
    st.session_state.chat = []
hist = st.session_state.chat
minutes = hours * 60                         # okno z panelu bocznego trafia do agenta


def _answer(question: str) -> None:
    with st.spinner("Asystent czyta dane…"):
        try:
            reply = (report(minutes, chosen) if question == "__raport__"
                     else ask(question, hist, minutes, chosen))
        except TypeError:                    # stary moduł agenta w pamięci procesu: bez okna i historii
            reply = report() if question == "__raport__" else ask(question)
    label = "Raport sytuacyjny" if question == "__raport__" else question
    hist.extend([{"role": "user", "content": f"{label}  \n_(okno: {hours} h)_"},
                 {"role": "assistant", "content": reply}])


@st.fragment                                  # interakcje odświeżają tylko panel, strona się nie przewija
def assistant_panel():
    st.caption(f"Analizuję ostatnie {hours} h dla: {', '.join(chosen)}. Zakres zmienisz w panelu bocznym.")
    pending = None
    c1, c2, c3 = st.columns(3)
    if c1.button("Raport sytuacyjny", width="stretch"):
        pending = "__raport__"
    if c2.button("Najbardziej zagrożone?", width="stretch"):
        pending = "Które lotnisko jest teraz najbardziej zagrożone i dlaczego?"
    if c3.button("Anomalie", width="stretch"):
        pending = "Jakie anomalie wykryto i co one oznaczają?"
    with st.form("pytanie", clear_on_submit=True, border=False):
        text = st.text_input("Pytanie", placeholder="np. Dlaczego Chicago O'Hare (ORD) ma dziś opóźnienia?",
                             label_visibility="collapsed")
        f1, f2 = st.columns([4, 1])
        if f1.form_submit_button("Zapytaj", type="primary", width="stretch") and text.strip():
            pending = text.strip()
        if f2.form_submit_button("Wyczyść", width="stretch"):
            hist.clear()
    if pending:
        _answer(pending)

    # Najnowsza wymiana jest zawsze pod polem pytania (bez wewnętrznego przewijania), starsze są zwinięte.
    if not hist:
        st.markdown("Zadaj pytanie albo użyj przycisków powyżej. Mogę odpowiedzieć o zagrożeniu, "
                    "przyczynach, anomaliach, pogodzie, trendzie, porównaniu lotnisk i zaleceniach.")
    else:
        for m in hist[-2:]:
            with st.chat_message(m["role"]):
                st.markdown(m["content"])
        older = [hist[i:i + 2] for i in range(len(hist) - 4, -1, -2)]      # od najnowszych do najstarszych
        if older:
            with st.expander(f"Wcześniejsze pytania ({len(older)})"):
                for pair in older:
                    with st.chat_message("user"):
                        st.markdown(pair[0]["content"])
                    with st.chat_message("assistant"):
                        st.markdown(pair[1]["content"])
    st.caption("Asystent tylko czyta dane i doradza. Decyzje podejmuje człowiek.")


with tab_ask:
    st.subheader("Asystent dyżurnego")
    assistant_panel()
