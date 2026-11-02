"""Dashboard dyzurnego (osoba D): ryzyko zaklocen i anomalie dla 5 lotnisk.

Uruchomienie: streamlit run dashboard/app.py
Zrodlo danych z panelu bocznego albo ze zmiennych: KAFKA_BOOTSTRAP (+ TOPIC_PREFIX) lub DASHBOARD_DATA (katalog z .jsonl).
"""
from __future__ import annotations

import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import altair as alt
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import data  # noqa: E402

AIRPORT_TZ = {"ATL": "America/New_York", "JFK": "America/New_York", "ORD": "America/Chicago",
              "DFW": "America/Chicago", "LAX": "America/Los_Angeles"}
AIRPORT_NAME = {"ATL": "Atlanta", "ORD": "Chicago O'Hare", "DFW": "Dallas/Fort Worth",
                "JFK": "Nowy Jork JFK", "LAX": "Los Angeles"}
LEVEL_PL = {"low": "niskie", "medium": "srednie", "high": "wysokie"}
LEVEL_COLOR = {"low": "#2e9d5b", "medium": "#d99a1e", "high": "#d6453d", None: "#8a8f98"}
TYPE_PL = {"holding": "krazenie", "go_around": "drugi krag", "departure_drop": "spadek odlotow"}
TYPE_COLOR = {"holding": "#5b6ee1", "go_around": "#d6453d", "departure_drop": "#d99a1e"}
AIRPORT_COLOR = ["#3b7dd8", "#d6453d", "#2e9d5b", "#8e5bd6", "#d99a1e"]

st.set_page_config(page_title="Ryzyko zaklocen lotow", page_icon="✈", layout="wide")

st.markdown("""
<style>
.block-container {padding-top: 1.6rem; padding-bottom: 2rem;}
.card {border: 1px solid rgba(128,128,128,.25); border-radius: 10px; padding: 12px 14px 10px;
       border-top: 5px solid var(--c); height: 100%;}
.card h3 {margin: 0; font-size: 1.15rem;}
.card .name {opacity: .65; font-size: .78rem; margin-bottom: 6px;}
.card .risk {font-size: 2rem; font-weight: 700; line-height: 1.1;}
.badge {display: inline-block; padding: 1px 8px; border-radius: 10px; color: white; font-size: .78rem;
        background: var(--c); font-weight: 600; vertical-align: middle; margin-left: 6px;}
.card .row {font-size: .82rem; margin-top: 3px;}
.card .muted {opacity: .6; font-size: .74rem; margin-top: 6px;}
.card .warn {color: #d6453d; font-size: .76rem; font-weight: 600; margin-top: 4px;}
</style>
""", unsafe_allow_html=True)


def local_time(ts: int, airport: str) -> str:
    return datetime.fromtimestamp(ts, ZoneInfo(AIRPORT_TZ[airport])).strftime("%H:%M")


def utc_time(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%H:%M")


def fmt(v, spec="", unit=""):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "-"
    return f"{v:{spec}}{unit}"


def xaxis(now: int, hours: float):
    # wspolny zakres osi czasu dla wszystkich wykresow: cale wybrane okno, nie tylko zakres danych
    return alt.X("time:T", title=None, axis=alt.Axis(format="%H:%M"),
                 scale=alt.Scale(domain=[pd.Timestamp(int(now - hours * 3600), unit="s", tz="UTC").isoformat(),
                                         pd.Timestamp(int(now), unit="s", tz="UTC").isoformat()]))


def sidebar():
    st.sidebar.header("Zrodlo danych")
    env_kafka = os.environ.get("KAFKA_BOOTSTRAP", "").strip()
    mode = st.sidebar.radio("Tryb", ["Kafka", "Pliki (demo / zrzut)"], index=0 if env_kafka else 1)
    if mode == "Kafka":
        boot = st.sidebar.text_input("Brokery", env_kafka or "n1:9092,n2:9092,n3:9092")
        prefix = st.sidebar.text_input("Prefiks tematow", os.environ.get("TOPIC_PREFIX", ""),
                                       help="pusty = tematy produkcyjne, np. dev-a- = tematy testowe A")
        source = data.KafkaSource(boot, prefix)
    else:
        folder = st.sidebar.text_input("Katalog z .jsonl", os.environ.get("DASHBOARD_DATA", str(data.ROOT / "out" / "demo")))
        source = data.FileSource(folder)
        if st.sidebar.button("Wygeneruj dane demo"):
            import demo
            demo.generate(Path(folder))
            st.cache_data.clear()
    st.sidebar.header("Widok")
    hours = st.sidebar.select_slider("Okno czasu", [1, 3, 6, 12, 24], value=6, format_func=lambda h: f"{h} h")
    airports = st.sidebar.multiselect("Lotniska", data.AIRPORTS, default=data.AIRPORTS)
    refresh = st.sidebar.select_slider("Odswiezanie", [15, 30, 60, 120], value=30, format_func=lambda s: f"co {s} s")
    st.sidebar.caption("Ryzyko liczy strumien A z regul na pogodzie. delay_prob to model B (AUC 0,63, "
                       "slaby predyktor: traktowac pomocniczo). Decyzje podejmuje dyzurny.")
    return source, hours, airports or data.AIRPORTS, refresh


@st.cache_data(ttl=10, show_spinner=False)
def fetch(_source, key: str, hours: float):
    # w trybie plikow "teraz" = ostatnia wiadomosc, zeby zrzut sprzed godziny nie wygladal na brak danych
    files = isinstance(_source, data.FileSource)
    return data.load(_source, None if files else int(time.time()), hours)


def cards(tables, airports, now):
    last_a = data.latest(tables["alerts"])
    last_w = data.latest(tables["weather.current"])
    an = tables["anomalies_window"]
    cols = st.columns(len(airports))
    for col, ap in zip(cols, airports):
        a, w = last_a.get(ap), last_w.get(ap)
        level = a["level"] if a else None
        color = LEVEL_COLOR.get(level, LEVEL_COLOR[None])
        n_an = int((an["airport"] == ap).sum()) if not an.empty else 0
        dp = a.get("delay_prob") if a else None
        rows = []
        if a:
            rows.append(f"powod: <b>{a['reason']}</b>")
            rows.append(f"samoloty w okolicy: {fmt(a['aircraft'], '.0f')}")
            rows.append(f"P(opoznienie &gt;15 min): {fmt(dp, '.0%')}")
        if w:
            rows.append(f"porywy {fmt(w['wind_gusts_10m'], '.0f', ' km/h')}, opady {fmt(w['precipitation'], '.1f', ' mm')}, "
                        f"chmury {fmt(w['cloud_cover'], '.0f', '%')}")
        rows.append(f"anomalie w oknie: <b>{n_an}</b>")
        stale = data.is_stale(a["ts"] if a else None, now)
        html = f"""
<div class="card" style="--c:{color}">
  <h3>{ap}<span class="badge" style="--c:{color}">{LEVEL_PL.get(level, 'brak danych')}</span></h3>
  <div class="name">{AIRPORT_NAME[ap]} &middot; {local_time(now, ap)} czasu lokalnego</div>
  <div class="risk">{fmt(a['risk'], '.2f') if a else '-'}</div>
  {''.join(f'<div class="row">{r}</div>' for r in rows)}
  {'<div class="warn">brak swiezych alertow (&gt;30 min)</div>' if stale else ''}
  <div class="muted">alert: {data.age_text(a['ts'] if a else None, now)}</div>
</div>"""
        col.markdown(html, unsafe_allow_html=True)


def risk_chart(alerts, airports, now, hours):
    df = alerts[alerts["airport"].isin(airports)]
    if df.empty:
        st.info("Brak alertow w wybranym oknie.")
        return
    color = alt.Color("airport:N", title="lotnisko", scale=alt.Scale(domain=data.AIRPORTS, range=AIRPORT_COLOR))
    base = alt.Chart(df).encode(x=xaxis(now, hours))
    line = base.mark_line(strokeWidth=2.2, interpolate="monotone").encode(
        y=alt.Y("risk:Q", title="ryzyko", scale=alt.Scale(domain=[0, 1])), color=color,
        tooltip=[alt.Tooltip("airport:N", title="lotnisko"), alt.Tooltip("time:T", title="czas", format="%H:%M"),
                 alt.Tooltip("risk:Q", title="ryzyko", format=".2f"), alt.Tooltip("level:N", title="poziom"),
                 alt.Tooltip("reason:N", title="powod"), alt.Tooltip("delay_prob:Q", title="delay_prob", format=".0%")])
    bands = alt.Chart(pd.DataFrame({"y": [0.33, 0.66], "t": ["srednie", "wysokie"]})).mark_rule(
        strokeDash=[4, 4], opacity=.5).encode(y="y:Q")
    labels = alt.Chart(pd.DataFrame({"y": [0.33, 0.66], "t": ["prog: srednie", "prog: wysokie"]})).mark_text(
        align="left", dx=4, dy=-6, opacity=.6, fontSize=11).encode(y="y:Q", text="t:N", x=alt.value(0))
    st.altair_chart((bands + labels + line).properties(height=280), width="stretch")


def prob_chart(alerts, airports, now, hours):
    df = alerts[alerts["airport"].isin(airports)].dropna(subset=["delay_prob"])
    if df.empty:
        st.caption("Brak pola delay_prob (strumien dziala bez modelu B).")
        return
    color = alt.Color("airport:N", title="lotnisko", scale=alt.Scale(domain=data.AIRPORTS, range=AIRPORT_COLOR))
    ch = alt.Chart(df).mark_line(strokeWidth=2, interpolate="monotone").encode(
        x=xaxis(now, hours),
        y=alt.Y("delay_prob:Q", title="P(opoznienie >15 min)", axis=alt.Axis(format="%"), scale=alt.Scale(domain=[0, 1])),
        color=color, tooltip=["airport", alt.Tooltip("delay_prob:Q", format=".0%"), alt.Tooltip("time:T", format="%H:%M")])
    st.altair_chart(ch.properties(height=200), width="stretch")


def weather_chart(weather, airports, now, hours):
    df = weather[weather["airport"].isin(airports)]
    if df.empty:
        st.caption("Brak danych z weather.current.")
        return
    color = alt.Color("airport:N", title="lotnisko", scale=alt.Scale(domain=data.AIRPORTS, range=AIRPORT_COLOR))
    base = alt.Chart(df).encode(x=xaxis(now, hours), color=color)
    g = base.mark_line(interpolate="monotone").encode(y=alt.Y("wind_gusts_10m:Q", title="porywy [km/h]"),
                                                      tooltip=["airport", "wind_gusts_10m", "precipitation"])
    p = base.mark_line(interpolate="step-after").encode(y=alt.Y("precipitation:Q", title="opady [mm]"),
                                                        tooltip=["airport", "precipitation"])
    c1, c2 = st.columns(2)
    c1.altair_chart(g.properties(height=180), width="stretch")
    c2.altair_chart(p.properties(height=180), width="stretch")


def anomalies_view(an, airports, hours, now):
    df = an[an["airport"].isin(airports)]
    if df.empty:
        st.info(f"Brak anomalii w ostatnich {hours} h.")
        return
    df = df.assign(typ=df["type"].map(TYPE_PL).fillna(df["type"]))
    types = [t for t in TYPE_PL if t in set(df["type"])] + sorted(set(df["type"]) - set(TYPE_PL))
    scale = alt.Scale(domain=[TYPE_PL.get(t, t) for t in types], range=[TYPE_COLOR.get(t, "#8a8f98") for t in types])
    left, right = st.columns([3, 2])
    timeline = alt.Chart(df).mark_point(filled=True, size=140, opacity=.9).encode(
        x=xaxis(now, hours),
        y=alt.Y("airport:N", title=None, sort=data.AIRPORTS),
        color=alt.Color("typ:N", title="typ", scale=scale),
        shape=alt.Shape("typ:N", title="typ", scale=alt.Scale(domain=scale.domain, range=["circle", "triangle-up", "square"])),
        tooltip=[alt.Tooltip("airport:N", title="lotnisko"), alt.Tooltip("typ:N", title="typ"),
                 alt.Tooltip("icao24:N"), alt.Tooltip("detail:N", title="opis"),
                 alt.Tooltip("time:T", title="czas", format="%H:%M")])
    left.altair_chart(timeline.properties(height=230), width="stretch")
    counts = data.anomaly_counts(df).assign(typ=lambda d: d["type"].map(TYPE_PL).fillna(d["type"]))
    bars = alt.Chart(counts).mark_bar().encode(
        y=alt.Y("airport:N", title=None, sort=data.AIRPORTS), x=alt.X("count:Q", title="liczba", axis=alt.Axis(tickMinStep=1)),
        color=alt.Color("typ:N", title="typ", scale=scale), tooltip=["airport", "typ", "count"])
    right.altair_chart(bars.properties(height=230), width="stretch")

    table = df.sort_values("ts", ascending=False).head(50)
    table = pd.DataFrame({
        "UTC": table["ts"].map(utc_time),
        "lokalnie": [local_time(t, a) for t, a in zip(table["ts"], table["airport"])],
        "lotnisko": table["airport"], "typ": table["typ"],
        "samolot": table["icao24"].fillna("cale lotnisko"), "opis": table["detail"]})
    st.dataframe(table, hide_index=True, width="stretch",
                 column_config={"opis": st.column_config.TextColumn(width="large")})


def positions_view(pos, anomalies, airports, now):
    if pos.empty:
        st.info("Brak swiezych pozycji z opensky.states (ostatnie 5 min).")
        return
    counts = pos.groupby("airport").size()
    choice = st.radio("Lotnisko", airports, horizontal=True, label_visibility="collapsed",
                      format_func=lambda a: f"{a} ({int(counts.get(a, 0))})", key="pos_airport")
    df = pos[pos["airport"] == choice].copy()
    if df.empty:
        st.info(f"Brak swiezych pozycji dla {choice}.")
        return
    flagged = set(anomalies[anomalies["airport"] == choice]["icao24"].dropna()) if not anomalies.empty else set()
    df["stan"] = df["on_ground"].map({True: "na ziemi", False: "w powietrzu"})
    df["anomalia"] = df["icao24"].isin(flagged)
    df["wysokosc"] = df["baro_altitude"].fillna(0)
    df["opis"] = df["callsign"].fillna(df["icao24"])
    lat0, lon0 = data.AIRPORT_POS[choice]
    corners = [(-.5, -.5), (-.5, .5), (.5, .5), (.5, -.5), (-.5, -.5)]
    box = pd.DataFrame({"lat": [lat0 + a for a, _ in corners], "lon": [lon0 + b for _, b in corners],
                        "i": range(len(corners))})
    frame_ = alt.Chart(box).mark_line(color="#9aa0a8", strokeDash=[4, 4]).encode(
        longitude="lon:Q", latitude="lat:Q", order="i:Q")
    planes = alt.Chart(df).mark_point(filled=True, size=70).encode(
        longitude="lon:Q", latitude="lat:Q",
        color=alt.Color("wysokosc:Q", title="wysokosc [m]", scale=alt.Scale(scheme="viridis", domain=[0, 5000])),
        shape=alt.Shape("stan:N", title=None, scale=alt.Scale(domain=["w powietrzu", "na ziemi"], range=["triangle-up", "square"])),
        tooltip=[alt.Tooltip("opis:N", title="lot"), "icao24:N", alt.Tooltip("baro_altitude:Q", title="wysokosc [m]"),
                 alt.Tooltip("velocity:Q", title="predkosc [m/s]"), alt.Tooltip("vertical_rate:Q", title="pion [m/s]"),
                 alt.Tooltip("stan:N")])
    rings = alt.Chart(df[df["anomalia"]]).mark_point(size=420, strokeWidth=2.5, color="#d6453d").encode(
        longitude="lon:Q", latitude="lat:Q", tooltip=[alt.Tooltip("opis:N", title="anomalia: lot")])
    center = alt.Chart(pd.DataFrame({"lat": [lat0], "lon": [lon0], "n": [choice]})).mark_point(
        shape="cross", size=300, color="#444", strokeWidth=2).encode(longitude="lon:Q", latitude="lat:Q")
    label = alt.Chart(pd.DataFrame({"lat": [lat0], "lon": [lon0], "n": [choice]})).mark_text(
        dy=-16, fontWeight="bold").encode(longitude="lon:Q", latitude="lat:Q", text="n:N")
    left, right = st.columns([3, 1])
    left.altair_chart((frame_ + planes + rings + center + label).project("mercator").properties(height=420),
                      width="stretch")
    right.metric("w powietrzu", int((~df["on_ground"]).sum()))
    right.metric("na ziemi", int(df["on_ground"].sum()))
    right.metric("z anomalia", int(df["anomalia"].sum()))
    right.caption(f"Box lotniska: srodek +-0,5 st. Ostatnia pozycja kazdego samolotu z 5 min, "
                  f"stan na {data.age_text(int(df['ts'].max()), now)}. Czerwony pierscien: samolot z tematu anomalies.")


def agent_view(source):
    with st.form("agent", clear_on_submit=False):
        q = st.text_input("Pytanie do agenta", placeholder="np. Dlaczego ORD ma dzis opoznienia?", key="agent_q")
        c1, c2 = st.columns([1, 5])
        ok = c1.form_submit_button("Zapytaj", key="agent_go")
        rep = c2.form_submit_button("Raport poranny", key="agent_report")
    if rep:
        with st.spinner("Agent przygotowuje raport..."):
            st.session_state["agent_answer"] = ask_agent(source, None)
    elif ok and q.strip():
        with st.spinner("Agent czyta tematy..."):
            st.session_state["agent_answer"] = ask_agent(source, q.strip())
    if st.session_state.get("agent_answer"):
        st.markdown(st.session_state["agent_answer"].replace("\n", "  \n"))


def ask_agent(source, question: str | None) -> str:
    """question=None: poranny raport"""
    try:
        import agent.tools as tools
        from agent import ask, report
    except Exception as e:  # brak modulu B
        return f"Agent niedostepny: {e}"
    # agent czyta te same dane co dashboard, kazdy temat raz na pytanie
    rows = {t: source.rows(t) for t in ("alerts", "anomalies", "weather.current")}
    now = st.session_state.get("now")
    saved = tools._rows, tools.CLOCK
    tools._rows = lambda topic: rows.get(topic, [])
    tools.CLOCK = (lambda: now) if now else None
    try:
        return report() if question is None else ask(question)
    except Exception as e:
        return f"Blad agenta: {e}"
    finally:
        tools._rows, tools.CLOCK = saved   # tylko na czas pytania


def main():
    source, hours, airports, refresh = sidebar()

    @st.fragment(run_every=refresh)
    def body():
        try:
            tables = fetch(source, source.label(), hours)
        except Exception as e:
            st.error(f"Nie udalo sie odczytac danych ({source.label()}): {e}")
            return
        now = tables["now"]
        st.session_state["now"] = now
        top_l, top_r = st.columns([3, 1])
        top_l.title("Ryzyko zaklocen lotow przez pogode")
        top_r.markdown(f"<div style='text-align:right;opacity:.65;padding-top:1.4rem'>{source.label()}<br>"
                       f"stan na {utc_time(now)} UTC</div>", unsafe_allow_html=True)
        if all(tables[t].empty for t in ("alerts", "anomalies", "weather.current")):
            st.warning("Brak danych. W trybie plikow kliknij 'Wygeneruj dane demo' w panelu bocznym, "
                       "w trybie Kafka sprawdz brokery i prefiks tematow.")
            return
        cards(tables, airports, now)
        st.caption("Osie czasu w strefie przegladarki, w karcie godzina lokalna lotniska.")
        st.subheader("Ryzyko w czasie")
        risk_chart(tables["alerts_window"], airports, now, hours)
        with st.expander("Prawdopodobienstwo opoznienia z modelu B (delay_prob)"):
            prob_chart(tables["alerts_window"], airports, now, hours)
        st.subheader(f"Anomalie ruchu (ostatnie {hours} h)")
        anomalies_view(tables["anomalies_window"], airports, hours, now)
        st.subheader("Samoloty w okolicy lotnisk (opensky.states)")
        positions_view(tables["positions"], tables["anomalies_window"], airports, now)
        st.subheader("Pogoda")
        weather_chart(tables["weather_window"], airports, now, hours)

    body()
    st.subheader("Agent")
    st.caption("Odpowiada tylko na podstawie tematow alerts, anomalies i weather.current. Decyzje podejmuje dyzurny.")
    agent_view(source)


main()
