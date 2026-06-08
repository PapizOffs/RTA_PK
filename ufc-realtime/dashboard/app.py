"""
app.py — Dashboard Streamlit dla pipeline'u UFC
"""

import json
import os
import threading
import time
from collections import deque, defaultdict
from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from kafka import KafkaConsumer


BOOTSTRAP    = os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_ODDS   = os.environ.get("KAFKA_TOPIC_ODDS",   "ufc-odds")
TOPIC_ALERTS = os.environ.get("KAFKA_TOPIC_ALERTS", "ufc-alerts")

ODDS_BUFFER_SIZE   = 2000
ALERTS_BUFFER_SIZE = 200


class SharedState:
    def __init__(self):
        self.odds_events: deque = deque(maxlen=ODDS_BUFFER_SIZE)
        self.alerts:      deque = deque(maxlen=ALERTS_BUFFER_SIZE)
        self.alert_counts = defaultdict(int)
        self.last_odds_ts = None
        self.last_alert_ts = None
        self.errors = []
        self.lock = threading.Lock()

    def add_odds(self, ev):
        with self.lock:
            self.odds_events.append(ev)
            self.last_odds_ts = datetime.now()

    def add_alert(self, a):
        with self.lock:
            self.alerts.appendleft(a)
            self.alert_counts[a.get("alert_type", "?")] += 1
            self.last_alert_ts = datetime.now()

    def snapshot(self):
        with self.lock:
            return {
                "odds":          list(self.odds_events),
                "alerts":        list(self.alerts),
                "alert_counts":  dict(self.alert_counts),
                "last_odds_ts":  self.last_odds_ts,
                "last_alert_ts": self.last_alert_ts,
                "errors":        list(self.errors),
            }


@st.cache_resource
def get_state() -> SharedState:
    
    state = SharedState()

    def consume(topic: str, callback):
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=BOOTSTRAP,
                group_id=f"ufc-dashboard-{topic}-{int(time.time())}",
                auto_offset_reset="latest",
                value_deserializer=lambda x: json.loads(x.decode("utf-8")),
            )
            for msg in consumer:
                callback(msg.value)
        except Exception as e:
            state.errors.append(f"{topic}: {e}")

    t1 = threading.Thread(target=consume, args=(TOPIC_ODDS,   state.add_odds),   daemon=True)
    t2 = threading.Thread(target=consume, args=(TOPIC_ALERTS, state.add_alert),  daemon=True)
    t1.start(); t2.start()

    return state



st.set_page_config(
    page_title="UFC Anomaly Dashboard",
    layout="wide",
    initial_sidebar_state="expanded",
)


st.markdown(
    "<meta http-equiv='refresh' content='2'>",
    unsafe_allow_html=True,
)

st.title("🥊 UFC Real-Time Betting Anomaly Detection")
st.caption(
    f"Kafka: `{BOOTSTRAP}` | topiki: `{TOPIC_ODDS}` → reguły (R1/R2/R3) + "
    f"ML (Isolation Forest) → `{TOPIC_ALERTS}`"
)

state = get_state()
snap = state.snapshot()


with st.sidebar:
    st.header("Status systemu")

    def fresh(ts, max_seconds=10):
        if ts is None: return False
        return (datetime.now() - ts).total_seconds() <= max_seconds

    st.metric(
        "Strumień ufc-odds",
        "🟢 ŻYWY" if fresh(snap["last_odds_ts"]) else "🔴 BRAK DANYCH",
        f"Ostatni: {snap['last_odds_ts'].strftime('%H:%M:%S') if snap['last_odds_ts'] else '—'}",
    )
    st.metric(
        "Strumień ufc-alerts",
        "🟢 ŻYWY" if fresh(snap["last_alert_ts"], 60) else "⚪ CISZA",
        f"Ostatni: {snap['last_alert_ts'].strftime('%H:%M:%S') if snap['last_alert_ts'] else '—'}",
    )

    st.divider()
    st.header("Filtry")

    fight_ids = sorted({ev["fight_id"] for ev in snap["odds"]})
    selected_fight = st.selectbox(
        "Walka (wykres kursu)",
        options=fight_ids if fight_ids else ["(brak danych)"],
        index=0,
    )

    if snap["errors"]:
        st.error("Błędy Kafki:")
        for e in snap["errors"][-3:]:
            st.code(e, language=None)



col1, col2, col3, col4, col5 = st.columns(5)
counts = snap["alert_counts"]
col1.metric("R1 — Sharp move",    counts.get("sharp_move", 0))
col2.metric("R2 — Steam move",    counts.get("steam_move", 0))
col3.metric("R3 — Volume spike",  counts.get("volume_spike", 0))
col4.metric("IF — ML anomaly",     counts.get("ml_anomaly", 0))
col5.metric("Eventów w buforze",   len(snap["odds"]))



st.subheader(f"Kurs zawodnika A — {selected_fight}")

odds_df = pd.DataFrame(snap["odds"])
if not odds_df.empty and selected_fight in odds_df["fight_id"].values:
    fight_df = odds_df[odds_df["fight_id"] == selected_fight].copy()
    fight_df["timestamp"] = pd.to_datetime(fight_df["timestamp"])
    fight_df = fight_df.sort_values("timestamp")

    fighter_a = fight_df["fighter_a"].iloc[-1]
    fighter_b = fight_df["fighter_b"].iloc[-1]
    st.caption(f"**{fighter_a}** vs **{fighter_b}**")

    fig = go.Figure()
    for bm in fight_df["bookmaker"].unique():
        sub = fight_df[fight_df["bookmaker"] == bm]
        fig.add_trace(go.Scatter(
            x=sub["timestamp"], y=sub["odds_a"],
            mode="lines+markers",
            name=bm,
            marker=dict(size=4),
        ))
    fig.update_layout(
        height=420,
        margin=dict(l=20, r=20, t=10, b=20),
        xaxis_title="Czas",
        yaxis_title="Kurs zawodnika A",
        legend=dict(orientation="h", yanchor="bottom", y=1.02),
    )
    st.plotly_chart(fig, use_container_width=True)
else:
    st.info("Brak danych dla tej walki. Czekaj kilka sekund...")



st.subheader("Ostatnie alerty (50)")

if snap["alerts"]:
    alerts_view = []
    for a in list(snap["alerts"])[:50]:
        details = a.get("details", {}) or {}
        if a.get("alert_type") == "sharp_move":
            short = f"pct={details.get('pct_change', 0):+.1%}"
        elif a.get("alert_type") == "steam_move":
            short = f"{details.get('direction','?').upper()} × {details.get('n_books_aligned')} books"
        elif a.get("alert_type") == "volume_spike":
            short = f"vol={details.get('total_volume')}"
        elif a.get("alert_type") == "ml_anomaly":
            short = f"score={details.get('anomaly_score', 0):.3f}"
        else:
            short = "—"
        alerts_view.append({
            "Typ":        a.get("alert_type", "?"),
            "Reguła":     a.get("rule", "?"),
            "Walka":      a.get("fight_id", "?"),
            "Bukmacher":  a.get("bookmaker") or "ALL",
            "Wykryto":    a.get("detected_at", "")[:19].replace("T", " "),
            "Szczegóły":  short,
        })
    st.dataframe(pd.DataFrame(alerts_view), use_container_width=True, hide_index=True)
else:
    st.info("Brak alertów. Producer + detector_rules.py muszą być uruchomione.")
