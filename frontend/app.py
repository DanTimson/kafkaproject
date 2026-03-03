import os
import time
import sqlite3

import pandas as pd
import streamlit as st

SQLITE_PATH = os.getenv("SQLITE_PATH", "/app/storage/metrics.sqlite")
REFRESH_SEC = float(os.getenv("REFRESH_SEC", "2"))

st.set_page_config(page_title="Online Retail — Kafka Metrics + Anomalies", layout="wide")
st.title("Online Retail — Kafka Metrics + Anomalies")

placeholder = st.empty()

def connect_db(path: str, retries: int = 120, sleep_s: float = 1.0) -> sqlite3.Connection:
    last_err = None
    for _ in range(retries):
        try:
            conn = sqlite3.connect(path, check_same_thread=False)
            conn.execute("SELECT 1")
            return conn
        except Exception as e:
            last_err = e
            time.sleep(sleep_s)
    raise RuntimeError(f"DB not available at {path}: {last_err}")

def safe_read_sql(db: sqlite3.Connection, q: str) -> pd.DataFrame:
    try:
        return pd.read_sql_query(q, db)
    except Exception as e:
        st.warning(f"SQL error: {e}")
        return pd.DataFrame()

def to_ts_dt(df: pd.DataFrame, col: str = "ts") -> pd.DataFrame:
    if df.empty or col not in df.columns:
        return df
    df = df.copy()
    df["ts_num"] = pd.to_numeric(df[col], errors="coerce")
    df["ts_dt"] = pd.to_datetime(df["ts_num"], unit="s", utc=True, errors="coerce")
    return df.dropna(subset=["ts_dt"])

db = connect_db(SQLITE_PATH)

while True:
    with placeholder.container():
        m = safe_read_sql(
            db,
            "SELECT * FROM metrics ORDER BY ts DESC LIMIT 300",
        )

        if m.empty:
            st.info("No metrics yet (waiting for metrics-consumer to write to SQLite).")
            time.sleep(REFRESH_SEC)
            st.rerun()

        m = to_ts_dt(m, "ts").sort_values("ts_dt")

        a = safe_read_sql(
            db,
            "SELECT ts, event_id, metric, value, z, country, stock_code "
            "FROM anomalies ORDER BY ts DESC LIMIT 50",
        )
        a = to_ts_dt(a, "ts")
        if not a.empty:
            a = a.sort_values("ts_dt", ascending=False)

        last = m.iloc[-1]

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Events (last window)", int(last.get("events", 0)))
        c2.metric("Revenue (last window)", "{:.2f}".format(float(last.get("revenue", 0.0))))
        c3.metric("Returns (last window)", int(last.get("returns", 0)))
        total_an = last.get("anomalies")
        if total_an is None:
            total_an = last.get("anomalies_total", 0)
        c4.metric("Anomalies (last window)", int(total_an))

        st.subheader("Events")
        st.line_chart(m.set_index("ts_dt")[["events"]])
        st.subheader("Revenue")
        st.line_chart(m.set_index("ts_dt")[["revenue"]])
        st.subheader("Anomalies by type")
        cols = [c for c in ["an_rev_qty", "an_price", "an_rate"] if c in m.columns]
        if cols:
            st.line_chart(m.set_index("ts_dt")[cols])
        else:
            st.info("No anomaly-type columns in metrics yet.")
            
        st.subheader("Return rate")
        if "return_rate" in m.columns:
            st.line_chart(m.set_index("ts_dt")[["return_rate"]])            
            
        st.subheader("Recent anomalies")
        if not a.empty:
            st.dataframe(
                a.sort_values("ts_dt", ascending=False)[
                    ["ts_dt", "event_id", "metric", "value", "z", "country", "stock_code"]
                ],
                use_container_width=True,
            )
        else:
            st.write("No anomalies yet.")
            
        if st.button("Reset dashboard state"):
            st.session_state.clear()
            st.rerun()


    time.sleep(REFRESH_SEC)
    st.rerun()