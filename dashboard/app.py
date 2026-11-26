"""SkyTrace dashboard (Streamlit). Reads the pipeline outputs in <processed>.

streamlit run dashboard/app.py
SKYTRACE_CONFIG=configs/project.yaml streamlit run dashboard/app.py   # another config
"""

from __future__ import annotations

import json
import os

import pandas as pd
import plotly.express as px
import pyarrow.dataset as ds
import streamlit as st

from skytrace.config import data_paths, load_config, study_days

CFG = load_config(os.environ.get("SKYTRACE_CONFIG"))
PATHS = data_paths(CFG)
R = PATHS.processed
DAYS = study_days(CFG)
REGION = CFG["region"].get("name", "study region").replace("_", " ").title()

st.set_page_config(page_title="SkyTrace", layout="wide")
st.title("SkyTrace")
st.caption(f"{REGION} · {DAYS[0]:%B %d}–{DAYS[-1]:%d, %Y} · UTC")
if not (R / "conditions").exists():
    st.error(f"No results in {R}. Run python jobs/run_pipeline.py first.")
    st.stop()

section = st.sidebar.radio(
    "Explore",
    [
        "Atmospheric conditions",
        "Airport routes",
        "Regional corridors",
        "Altitude experiments",
        "Spark scaling",
        "Stream progress",
    ],
)

if section == "Atmospheric conditions":
    cond = pd.read_parquet(R / "conditions")
    cond["day"] = cond.day.astype(str)
    day = st.selectbox("Day", sorted(cond.day.unique()))
    a = cond[cond.day == day].copy()
    a["Favorable (%)"] = 100 * a.favorable / a.valid
    st.plotly_chart(
        px.density_heatmap(
            a,
            x="hour_utc",
            y="altitude_band_ft",
            z="Favorable (%)",
            histfunc="avg",
            nbinsx=24,
            nbinsy=a.altitude_band_ft.nunique(),
            labels={"hour_utc": "UTC hour", "altitude_band_ft": "Altitude band (ft)"},
        )
    )
    st.caption("Bands are 2,000 ft tall. Percentages use positions with valid weather matches.")
    st.dataframe(a, hide_index=True)

elif section == "Airport routes":
    path = R / "route_exposure.csv"
    if not path.exists():
        st.info("No airport routes: run jobs/build_routes.py, then jobs/build_summaries.py.")
        st.stop()
    pairs = pd.read_csv(path)
    origin = st.selectbox("Departure airport", sorted(pairs.origin.unique()))
    subset = pairs[pairs.origin == origin].copy()
    subset["exposure_hours"] = subset.pcr_seconds / 3600
    st.plotly_chart(
        px.bar(subset.nlargest(15, "exposure_hours"), x="destination", y="exposure_hours")
    )
    st.caption(
        "Unique matches to reported domestic flights. Exposure is time spent in favorable air."
    )
    st.dataframe(subset, hide_index=True)
    scen = R / "altitude_scenarios.csv"
    if scen.exists():
        modeled = pd.read_csv(scen)
        if "origin" in modeled:
            baseline = modeled[(modeled.shift_ft == 0) & (modeled.origin == origin)].copy()
            if len(baseline):
                baseline["baseline_EF_TJ"] = baseline.energy_forcing_J / 1e12
                st.subheader("Modeled cruise sections on these routes")
                st.dataframe(
                    baseline[
                        [
                            "flight_id",
                            "origin",
                            "destination",
                            "modeled_type",
                            "baseline_EF_TJ",
                            "fuel_kg",
                        ]
                    ],
                    hide_index=True,
                )

elif section == "Regional corridors":
    c = pd.read_parquet(R / "corridors")
    c["favorable_hours"] = c.pcr_seconds / 3600
    c = c.sort_values("favorable_hours", ascending=False).reset_index(drop=True)
    st.caption("Entry and exit are the first and last observed 1° cells inside the region.")
    st.dataframe(c.head(30), hide_index=True)
    f = pd.read_parquet(R / "flight_screening").sort_values("pcr_seconds", ascending=False)
    row = st.selectbox(
        "Inspect corridor",
        list(c.head(30).index),
        format_func=lambda i: f"{c.loc[i, 'entry_cell']} → {c.loc[i, 'exit_cell']}",
    )
    legs = f[(f.entry_cell == c.loc[row, "entry_cell"]) & (f.exit_cell == c.loc[row, "exit_cell"])]
    fid = st.selectbox("Regional flight segment", legs.flight_id.head(100))
    track = (
        ds.dataset(R / "waypoints", format="parquet", partitioning="hive")
        .to_table(columns=["ts", "lon", "lat", "pcr_0"], filter=ds.field("flight_id") == fid)
        .to_pandas()
        .sort_values("ts")
    )
    st.plotly_chart(
        px.scatter(
            track,
            x="lon",
            y="lat",
            color=track.pcr_0.map({1: "Favorable", 0: "Other"}).fillna("Missing weather"),
            hover_data=["ts"],
            labels={"color": "Conditions", "lon": "longitude", "lat": "latitude"},
        )
    )

elif section == "Altitude experiments":
    path = R / "altitude_scenarios.csv"
    if not path.exists():
        st.info("No model runs yet: run jobs/run_models.py.")
        st.stop()
    a = pd.read_csv(path)
    fid = st.selectbox("Modeled cruise segment", a.flight_id.unique())
    v = a[a.flight_id == fid].copy()
    v["avoided_EF_TJ"] = v.avoided_ef_J / 1e12
    st.plotly_chart(
        px.scatter(
            v,
            x="extra_fuel_kg",
            y="avoided_EF_TJ",
            text="shift_ft",
            hover_data=["modeled_type", "extra_co2_kg"],
        )
    )
    st.caption(
        "Positive avoided energy forcing means less modeled warming. "
        "Fuel compares cruise sections and excludes level transitions."
    )
    st.dataframe(v, hide_index=True)

elif section == "Spark scaling":
    path = R / "spark_benchmarks.csv"
    if not path.exists():
        st.info("No benchmark yet: run python jobs/benchmark.py.")
        st.stop()
    a = pd.read_csv(path)
    v = (
        a[(a.partitions == 4) & a.weather_reuse & (a.layout == "round_robin")]
        .groupby(["master", "positions"], as_index=False)
        .seconds.median()
    )
    st.plotly_chart(
        px.line(
            v,
            x="positions",
            y="seconds",
            color="master",
            markers=True,
            labels={"seconds": "Median matching time (s)"},
        )
    )
    st.dataframe(a, hide_index=True)

else:
    src = st.radio("Stream", ["Historical replay", "Active watch"])
    path = (
        R / "stream_progress.json"
        if src == "Historical replay"
        else PATHS.stream / "live" / "progress.json"
    )
    if path.exists():
        progress = json.loads(path.read_text())
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "batch": x["batchId"],
                        "input_rows": x["numInputRows"],
                        "trigger_ms": x["durationMs"].get("triggerExecution"),
                        "timestamp": x["timestamp"],
                    }
                    for x in progress
                ]
            ),
            hide_index=True,
        )
    else:
        st.info("No batches published for this stream yet.")
    st.button("Refresh")
