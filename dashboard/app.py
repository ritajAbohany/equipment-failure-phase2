"""Real-time equipment failure dashboard (the "Visualization" box).

Reads the predictions that the Spark consumer saves in MongoDB and
redraws itself every few seconds with st.fragment(run_every=...),
so new Kafka messages appear without reloading the page.
"""
import os
from datetime import datetime, timezone

import pandas as pd
import plotly.express as px
import streamlit as st
from pymongo import DESCENDING, MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "equipment_monitoring")

RISK_ORDER = ["HIGH", "MEDIUM", "LOW"]
RISK_COLORS = {"HIGH": "#dc3c3d", "MEDIUM": "#f2a600", "LOW": "#0aac23"}   # status colours
BLUE = "#257de0"
INK, INK_2, GRID = "#191919", "#666666", "#e7e7e7"

st.set_page_config(page_title="Equipment Failure – Live Monitoring", layout="wide")


@st.cache_resource
def get_db():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)[MONGO_DB]


def load_window(limit):
    """Latest `limit` predictions, newest first."""
    cursor = (get_db()["predictions"].find({}, {"alerts": 1, "risk_level": 1, "group_id": 1,
                                                 "failure_probability": 1, "label": 1,
                                                 "event_time": 1, "processed_at": 1,
                                                 "main_driver": 1, "is_anomaly": 1,
                                                 "corrective_action": 1, "temperature_c": 1,
                                                 "vibration_mm_s": 1, "pressure_bar": 1,
                                                 "load_pct": 1, "hours_since_service": 1,
                                                 "temperature_above_reference_c": 1})
              .sort("processed_at", DESCENDING).limit(limit))
    df = pd.DataFrame(list(cursor))
    if df.empty:
        return df
    for column in ("event_time", "processed_at"):
        df[column] = pd.to_datetime(df[column], utc=True)
    return df


def style(fig, height=300):
    fig.update_layout(height=height, margin=dict(l=10, r=10, t=75, b=10),
                      plot_bgcolor="white", paper_bgcolor="white",
                      font=dict(color=INK_2, size=12), title_font=dict(color=INK, size=15),
                      legend=dict(orientation="h", yanchor="bottom", y=1.01, x=0, title=None),
                      title=dict(y=0.97, yanchor="top"),
                      bargap=0.25)
    fig.update_xaxes(showgrid=False, linecolor=GRID)
    fig.update_yaxes(gridcolor=GRID, zeroline=False)
    fig.update_traces(marker_line_color="white", marker_line_width=1, selector=dict(type="bar"))
    return fig


def insights(df, flagged, recall, model_info):
    """Plain-language findings from the current window."""
    lines = []
    by_line = (df.groupby("group_id")["failure_probability"].mean().sort_values(ascending=False))
    worst = by_line.index[0]
    lines.append(f"**Line {worst}** has the highest average failure risk "
                 f"({by_line.iloc[0]:.0%}). Inspect it first.")
    drivers = flagged["main_driver"].value_counts()
    drivers = drivers[~drivers.index.str.startswith("No rule")]
    if not drivers.empty:
        lines.append(f"**{drivers.index[0]}** is the most common driver among high and medium "
                     f"risk readings ({drivers.iloc[0]} of {len(flagged)}).")
    faults = df["alerts"].apply(lambda a: "sensor_fault" in a).mean()
    if faults > 0.005:
        lines.append(f"**{faults:.1%}** of readings had a missing or invalid sensor value. "
                     "Check sensor calibration.")
    if recall is not None:
        tested = model_info.get("at_high_threshold", {}).get("recall")
        note = (f" The 0.5 threshold alone caught {tested:.0%} in testing, which is why the "
                "MEDIUM tier exists." if tested is not None else "")
        lines.append(f"Flagging HIGH and MEDIUM risk catches **{recall:.0%}** of the actual "
                     f"failures in this window.{note}")
    return lines


# ---------------- Sidebar ----------------
st.sidebar.header("Settings")
window = st.sidebar.slider("Readings in view", 500, 20000, 3000, step=500)
refresh = st.sidebar.slider("Refresh every (seconds)", 2, 30, 3)
st.sidebar.caption("Pipeline: Kafka → Spark Structured Streaming + MLlib → MongoDB → this dashboard")


@st.fragment(run_every=refresh)
def live_dashboard():
    st.title("Equipment Failure – Live Monitoring")
    try:
        df = load_window(window)
        total = get_db()["predictions"].estimated_document_count()
        model_info = get_db()["model_info"].find_one({"_id": "current"}) or {}
    except Exception as error:                                   # noqa: BLE001
        st.error(f"Cannot reach MongoDB at {MONGO_URI}: {error}")
        return
    if df.empty:
        st.info("Waiting for data. Start the producer and the Spark consumer; "
                "this page refreshes automatically.")
        return

    now = datetime.now(timezone.utc)
    last_minute = df[df["processed_at"] >= now - pd.Timedelta(minutes=1)]
    latency = (df.head(200)["processed_at"] - df.head(200)["event_time"]).dt.total_seconds().median()
    df["main_driver"] = df["main_driver"].replace("None", "No rule triggered (model only)")
    flagged = df[df["risk_level"].isin(["HIGH", "MEDIUM"])]
    failures = df[df["label"] == 1]
    recall = (failures["risk_level"].isin(["HIGH", "MEDIUM"]).mean() if len(failures) else None)
    precision = (flagged["label"].mean() if len(flagged) else None)
    seconds_ago = (now - df["processed_at"].iloc[0]).total_seconds()

    st.caption(f"{'🟢 Live' if seconds_ago < 30 else '⚪ No new data'} · last reading processed "
               f"{seconds_ago:.0f} s ago · showing the latest {len(df):,} readings · "
               f"refreshes every {refresh} s")

    # ---- Pipeline health ----
    c = st.columns(4)
    c[0].metric("Readings processed (total)", f"{total:,}")
    c[1].metric("Throughput", f"{len(last_minute):,} / min")
    c[2].metric("End-to-end latency", f"{latency:.1f} s", help="Producer send time → saved in MongoDB")
    c[3].metric("Lines reporting", f"{df['group_id'].nunique()} / 100")

    # ---- Equipment KPIs ----
    c = st.columns(5)
    c[0].metric("🔴 HIGH risk", f"{(df['risk_level'] == 'HIGH').sum():,}",
                help="Failure probability ≥ 50 %")
    c[1].metric("🟠 MEDIUM risk", f"{(df['risk_level'] == 'MEDIUM').sum():,}",
                help="Failure probability 25–50 %")
    c[2].metric("Anomalies", f"{df['is_anomaly'].mean():.1%}",
                help="Vibration or temperature above the 99th percentile, or a faulty sensor")
    c[3].metric("Actual failure rate", f"{df['label'].mean():.1%}",
                help="Ground-truth label sent by the simulator")
    c[4].metric("Live recall / precision",
                f"{recall:.0%} / {precision:.0%}" if recall is not None and precision is not None
                else "–", help="Readings flagged HIGH or MEDIUM vs. actual failures")

    # ---- Insights ----
    st.subheader("Insights")
    for line in insights(df, flagged, recall, model_info):
        st.markdown(f"- {line}")

    # ---- Charts row 1 ----
    left, right = st.columns([3, 2])
    timeline = df.assign(bucket=df["processed_at"].dt.floor("15s"))
    counts = (timeline.groupby(["bucket", "risk_level"]).size().reset_index(name="readings"))
    fig = px.bar(counts, x="bucket", y="readings", color="risk_level",
                 category_orders={"risk_level": RISK_ORDER}, color_discrete_map=RISK_COLORS,
                 title="Readings by risk level (15-second buckets)",
                 labels={"bucket": "", "readings": "Readings", "risk_level": "Risk"})
    left.plotly_chart(style(fig), use_container_width=True)

    lines = (df.groupby("group_id").agg(avg_risk=("failure_probability", "mean"),
                                        high=("risk_level", lambda s: (s == "HIGH").sum()),
                                        readings=("risk_level", "size"))
             .sort_values("avg_risk", ascending=False).head(10).reset_index())
    lines["line"] = "Line " + lines["group_id"].astype(str)
    fig = px.bar(lines, x="avg_risk", y="line", orientation="h",
                 title="Lines to inspect first (average failure probability)",
                 hover_data={"high": True, "readings": True, "line": False},
                 labels={"avg_risk": "Average failure probability", "line": "",
                         "high": "HIGH alerts", "readings": "Readings"},
                 color_discrete_sequence=[BLUE])
    fig.update_yaxes(autorange="reversed")
    fig.update_xaxes(tickformat=".0%")
    right.plotly_chart(style(fig), use_container_width=True)

    # ---- Charts row 2 ----
    left, right = st.columns(2)
    drivers = flagged["main_driver"].value_counts().reset_index()
    drivers.columns = ["driver", "readings"]
    fig = px.bar(drivers, x="readings", y="driver", orientation="h",
                 title="Main drivers of HIGH and MEDIUM risk",
                 labels={"readings": "Readings", "driver": ""},
                 color_discrete_sequence=[BLUE])
    fig.update_yaxes(autorange="reversed")
    left.plotly_chart(style(fig), use_container_width=True)

    sample = df.head(1500).dropna(subset=["vibration_mm_s", "temperature_above_reference_c"])
    fig = px.scatter(sample, x="vibration_mm_s", y="temperature_above_reference_c",
                     color="risk_level", category_orders={"risk_level": RISK_ORDER},
                     color_discrete_map=RISK_COLORS, opacity=0.7,
                     hover_data={"group_id": True, "failure_probability": ":.0%"},
                     title="Vibration vs. temperature above reference",
                     labels={"vibration_mm_s": "Vibration (mm/s)",
                             "temperature_above_reference_c": "Temp. above reference (°C)",
                             "risk_level": "Risk", "group_id": "Line",
                             "failure_probability": "Failure probability"})
    fig.update_traces(marker=dict(size=8, line=dict(color="white", width=1)))
    right.plotly_chart(style(fig), use_container_width=True)

    # ---- Corrective actions ----
    st.subheader("Corrective actions")
    actions = (flagged.groupby("main_driver")
               .agg(readings=("risk_level", "size"),
                    high=("risk_level", lambda s: (s == "HIGH").sum()),
                    lines=("group_id", lambda s: ", ".join(str(x) for x in
                                                           s.value_counts().index[:5])))
               .sort_values(["high", "readings"], ascending=False).reset_index())
    if not actions.empty:
        actions["recommended action"] = actions["main_driver"].map(
            lambda d: flagged.loc[flagged["main_driver"] == d, "corrective_action"]
            .str.replace(r"^(Inspect within 24 h\.|Add to this shift's inspection list\.) ", "",
                         regex=True).iloc[0])
        actions = actions.rename(columns={"main_driver": "driver", "readings": "flagged readings",
                                          "high": "HIGH", "lines": "most affected lines"})
        st.dataframe(actions[["driver", "recommended action", "flagged readings", "HIGH",
                              "most affected lines"]], hide_index=True, use_container_width=True)

    st.markdown("**Latest HIGH-risk readings**")
    latest = df[df["risk_level"] == "HIGH"].head(15).copy()
    latest["time"] = latest["processed_at"].dt.strftime("%H:%M:%S")
    latest["probability"] = (latest["failure_probability"] * 100).round(0).astype(int).astype(str) + " %"
    st.dataframe(latest[["time", "group_id", "probability", "main_driver", "vibration_mm_s",
                         "temperature_c", "pressure_bar", "load_pct", "corrective_action"]]
                 .rename(columns={"group_id": "line", "main_driver": "driver"}),
                 hide_index=True, use_container_width=True)

    # ---- Model card ----
    with st.expander("Model details (trained by spark/train_model.py)"):
        if model_info:
            m = st.columns(4)
            m[0].metric("ROC-AUC (test)", model_info.get("roc_auc"))
            m[1].metric("PR-AUC (test)", model_info.get("pr_auc"))
            hi, med = model_info["at_high_threshold"], model_info["at_medium_threshold"]
            m[2].metric("Recall @0.50 → @0.25", f"{hi['recall']:.0%} → {med['recall']:.0%}")
            m[3].metric("F1 @0.50 → @0.25", f"{hi['f1']:.2f} → {med['f1']:.2f}")
            importance = (pd.Series(model_info["feature_importance"]).sort_values()
                          .reset_index())
            importance.columns = ["feature", "importance"]
            fig = px.bar(importance, x="importance", y="feature", orientation="h",
                         title=model_info.get("model", "Model") + " – feature importance",
                         labels={"feature": "", "importance": "Importance"},
                         color_discrete_sequence=[BLUE])
            st.plotly_chart(style(fig, 320), use_container_width=True)

    st.download_button("Download current view as CSV (for Power BI / Excel)",
                       df.drop(columns=["_id"]).to_csv(index=False).encode("utf-8"),
                       file_name="equipment_predictions.csv", mime="text/csv")


live_dashboard()
