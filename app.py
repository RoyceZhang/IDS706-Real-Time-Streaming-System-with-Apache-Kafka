"""Streamlit dashboard for the cold-chain telemetry pipeline."""

from contextlib import closing
from datetime import datetime, timedelta, timezone

import altair as alt
import pandas as pd
import streamlit as st

from coldchain.events import ZONES
from coldchain.model import EXCURSION_C, SCORE_LIMIT
from coldchain.runtime import LiveRuntime
from coldchain.store import connect

st.set_page_config(page_title="Cold Chain Monitor", page_icon="❄️", layout="wide")
st.title("Cold Chain Monitor")
st.caption("Synthetic warehouse telemetry · Apache Kafka → SQLite → Streamlit")

ZONES_ORDER = [zone for zone, *_ in ZONES.values()]
ZONE_COLORS = ["#61dac6", "#8ca7fc", "#e9c27c", "#d59cec"]
ALERT_COLOR = "#ff927d"


@st.cache_resource
def live_runtime() -> LiveRuntime:
    return LiveRuntime()


def utc_string(value: datetime) -> str:
    return value.isoformat(timespec="milliseconds")


def read_snapshot(runtime: LiveRuntime, now: datetime):
    since = utc_string(now - timedelta(minutes=5))
    recent = utc_string(now - timedelta(seconds=60))
    with closing(connect(runtime.path)) as db, db:
        # One read transaction keeps both independently written tables in view
        # at a consistent SQLite snapshot.
        db.execute("BEGIN")
        total, latest = db.execute("SELECT count(*), max(observed_at) FROM telemetry").fetchone()
        per_minute = db.execute(
            "SELECT count(*) FROM telemetry WHERE observed_at >= ?", (recent,)
        ).fetchone()[0]
        readings = pd.read_sql_query(
            """
            SELECT observed_at, zone, temperature_c, humidity_pct, door_open, compressor_on
            FROM telemetry WHERE observed_at >= ? ORDER BY observed_at
            """,
            db,
            params=(since,),
        )
        analysis = pd.read_sql_query(
            """
            SELECT observed_at, zone, temperature_c, excursion, baseline_c, warming_score, anomaly
            FROM analysis WHERE observed_at >= ? ORDER BY observed_at
            """,
            db,
            params=(since,),
        )
    for frame in (readings, analysis):
        frame["observed_at"] = pd.to_datetime(frame["observed_at"], utc=True)
    return total, latest, per_minute, readings, analysis


def zone_color(legend=True):
    return alt.Color(
        "zone:N",
        title="Zone",
        scale=alt.Scale(domain=ZONES_ORDER, range=ZONE_COLORS),
        legend=alt.Legend(orient="top") if legend else None,
    )


def time_axis():
    return alt.X("observed_at:T", title="Time (UTC)", scale=alt.Scale(type="utc"))


def line_chart(frame, value, limit, title, tooltip):
    metric = alt.Y(f"{value}:Q", title=title, scale=alt.Scale(zero=False))
    series = alt.Chart(frame).mark_line(strokeWidth=2).encode(
        x=time_axis(),
        y=metric,
        color=zone_color(),
        tooltip=[alt.Tooltip("zone:N", title="Zone"), *tooltip],
    )
    threshold = alt.Chart(pd.DataFrame({"threshold": [limit]})).mark_rule(
        color=ALERT_COLOR, strokeDash=[5, 5]
    ).encode(y=alt.Y("threshold:Q"))
    return series, threshold


@st.fragment(run_every="2s")
def show_live(runtime: LiveRuntime) -> None:
    now = datetime.now(timezone.utc)
    total, latest, per_minute, readings, analysis = read_snapshot(runtime, now)
    if runtime.error:
        st.warning("Pipeline is restarting. Check the server logs if the interruption persists.")
    elif latest is None:
        st.info("Starting Kafka and waiting for the first readings. This panel refreshes automatically.")
    else:
        age = max(0, (now - datetime.fromisoformat(latest)).total_seconds())
        if age <= 10:
            st.caption(f"● Live · latest reading {age:.1f}s ago · refreshes every 2s")
        else:
            st.warning(f"No new readings for {age:.0f} seconds. The pipeline may be reconnecting.")

    stations = st.columns(4)
    stations[0].metric("Readings stored", f"{total:,}")
    stations[1].metric("Readings · 60 sec", f"{per_minute:,}")
    stations[2].metric("Excursions · 5 min", f"{int(analysis['excursion'].sum()):,}")
    stations[3].metric("Anomalies · 5 min", f"{int(analysis['anomaly'].sum()):,}")
    if readings.empty or analysis.empty:
        return

    st.caption("Charts and alert table cover the last five minutes.")
    temperatures, excursions = st.columns([3, 2])
    with temperatures:
        st.subheader("Temperature by zone")
        curve, limit = line_chart(
            readings, "temperature_c", EXCURSION_C, "Temperature (°C)",
            [
                alt.Tooltip("temperature_c:Q", title="Temperature (°C)", format=".2f"),
                alt.Tooltip("humidity_pct:Q", title="Humidity (%)", format=".1f"),
                alt.Tooltip("door_open:Q", title="Door open (1 = yes)"),
            ],
        )
        st.altair_chart((curve + limit).properties(height=235), use_container_width=True)
        st.caption("Dashed line marks the demo's 5 °C excursion threshold.")

    with excursions:
        st.subheader("Excursions by zone")
        counts = (
            analysis.groupby("zone")["excursion"].sum()
            .reindex(ZONES_ORDER, fill_value=0).rename("count").reset_index()
        )
        bars = alt.Chart(counts).mark_bar(cornerRadiusEnd=4, size=25).encode(
            x=alt.X("count:Q", title="Readings above 5 °C", axis=alt.Axis(tickMinStep=1)),
            y=alt.Y("zone:N", title=None, sort=ZONES_ORDER),
            color=zone_color(legend=False),
            tooltip=[alt.Tooltip("zone:N", title="Zone"), alt.Tooltip("count:Q", title="Readings")],
        )
        st.altair_chart(bars.properties(height=235), use_container_width=True)

    st.subheader("Unusual warming")
    scored = analysis.dropna(subset=["warming_score"])
    score_tip = [
        alt.Tooltip("warming_score:Q", title="Warming score", format=".2f"),
        alt.Tooltip("baseline_c:Q", title="Prior baseline (°C)", format=".2f"),
        alt.Tooltip("temperature_c:Q", title="Temperature (°C)", format=".2f"),
    ]
    curve, limit = line_chart(scored, "warming_score", SCORE_LIMIT, "Warming score", score_tip)
    alerts = scored[scored["anomaly"] == 1]
    points = alt.Chart(alerts).mark_point(filled=True, color=ALERT_COLOR, size=52).encode(
        x=time_axis(), y="warming_score:Q",
        tooltip=[alt.Tooltip("zone:N", title="Zone"), *score_tip],
    )
    st.altair_chart((curve + limit + points).properties(height=225), use_container_width=True)
    st.caption("A marker indicates a score ≥ 3 and a rise of at least 1.5 °C over the sensor's prior baseline.")

    st.subheader("Recent alerts")
    recent = analysis[(analysis["excursion"] == 1) | (analysis["anomaly"] == 1)].tail(8)
    if recent.empty:
        st.caption("No excursions or anomalies in the current window.")
    else:
        display = recent.iloc[::-1][
            ["observed_at", "zone", "temperature_c", "baseline_c", "warming_score",
             "excursion", "anomaly"]
        ].copy()
        display["observed_at"] = display["observed_at"].dt.strftime("%H:%M:%S")
        display[["excursion", "anomaly"]] = display[["excursion", "anomaly"]].astype(bool)
        st.dataframe(
            display,
            hide_index=True,
            use_container_width=True,
            column_config={
                "observed_at": "Time (UTC)",
                "zone": "Zone",
                "temperature_c": st.column_config.NumberColumn("Temp. (°C)", format="%.2f"),
                "baseline_c": st.column_config.NumberColumn("Baseline (°C)", format="%.2f"),
                "warming_score": st.column_config.NumberColumn("Score", format="%.2f"),
                "excursion": "Excursion",
                "anomaly": "Anomaly",
            },
        )


show_live(live_runtime())
