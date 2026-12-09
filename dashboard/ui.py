"""Shared pieces of the SkyTrace dashboard: theme, chart style, cached data loading
and small layout components. Every page in dashboard/views/ imports this module.

Colours follow one validated palette (categorical slots 1-3 pass the colour-blind
checks for scatter and map use): blue for the main series, a blue ramp for
magnitudes, and blue <-> red for cooling <-> warming.
"""

from __future__ import annotations

import json
import os
import re
from contextlib import contextmanager
from datetime import timedelta

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import plotly.io as pio
import pyarrow.dataset as ds
import streamlit as st

from skytrace.config import data_paths, load_config, study_days
from skytrace.modeling.cocip import KG_CO2_PER_KG_FUEL
from skytrace.modeling.screening import flag_column

CFG = load_config(os.environ.get("SKYTRACE_CONFIG"))
PATHS = data_paths(CFG)
R = PATHS.processed
DAYS = study_days(CFG)
DAY_KEYS = [f"{d:%Y-%m-%d}" for d in DAYS]
DAY_LABELS = {f"{d:%Y-%m-%d}": f"{d:%a %d}" for d in DAYS}
_r = CFG["region"]
REGION_BOX = (_r["lat_min"], _r["lat_max"], _r["lon_min"], _r["lon_max"])
SCOPE = (
    f"{DAYS[0]:%b %d}–{DAYS[-1]:%d, %Y} · "
    f"{_r['lat_min']:g}–{_r['lat_max']:g}°N, {abs(_r['lon_min']):g}–{abs(_r['lon_max']):g}°W · "
    f"cruise at or above {CFG['flights']['min_altitude_m']:,} m"
)

# ---------------------------------------------------------------------- colours

INK = "#191919"
INK2 = "#666666"
GRID = "#e7e7e7"
AXIS = "#c2c2c2"
MUTED = "#cfd5dd"  # de-emphasised marks
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
CATEGORICAL = [BLUE, ORANGE, AQUA, "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
SEQUENTIAL = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
WARM, COOL = "#d43d3e", "#2370cd"
# Cooling (blue) <-> warming (red), gray midpoint, four steps per arm.
DIVERGING = [
    [0.0, "#0f4a96"],
    [0.17, "#2370cd"],
    [0.33, "#6aabf1"],
    [0.45, "#b6d5f8"],
    [0.5, "#efefef"],
    [0.55, "#f9c9c9"],
    [0.67, "#f08a8a"],
    [0.83, "#d43d3e"],
    [1.0, "#9b1c1d"],
]
FONT = '"Source Sans Pro", "Source Sans 3", system-ui, -apple-system, "Segoe UI", sans-serif'
CONDITION_COLORS = {
    "Contrail-prone": ORANGE,
    "Not contrail-prone": BLUE,
    "No weather": MUTED,
}
# One fixed colour per altitude change, in the configured order (+4,000 ft first).
SHIFTS = sorted((int(s) for s in CFG["contrails"]["altitude_shifts_ft"] if int(s)), reverse=True)
SHIFT_COLORS = {
    f"{'+' if s > 0 else '−'}{abs(s):,} ft": c
    for s, c in zip(SHIFTS, [BLUE, ORANGE, AQUA, "#f2a600"], strict=False)
}


def _template() -> go.layout.Template:
    axis = {
        "gridcolor": GRID,
        "linecolor": AXIS,
        "zeroline": False,
        "ticks": "",
        "tickfont": {"color": INK2, "size": 12},
        "title": {"font": {"color": INK2, "size": 12}},
        "automargin": True,
    }
    t = go.layout.Template()
    t.layout = go.Layout(
        font={"family": FONT, "size": 13, "color": INK},
        paper_bgcolor="#ffffff",
        plot_bgcolor="#ffffff",
        colorway=CATEGORICAL,
        margin={"l": 4, "r": 12, "t": 8, "b": 4},
        hoverlabel={
            "bgcolor": "#ffffff",
            "bordercolor": "#d0d4da",
            "font": {"color": INK, "size": 13, "family": FONT},
        },
        legend={
            "orientation": "h",
            "x": 0,
            "xanchor": "left",
            "y": 1.02,
            "yanchor": "bottom",
            "font": {"color": INK2, "size": 12},
            "bgcolor": "rgba(0,0,0,0)",
            "title": {"text": ""},
        },
        xaxis=dict(axis, showline=True, ticklabelstandoff=4),
        yaxis=dict(axis, showline=False, ticklabelstandoff=8),
        bargap=0.3,
        barcornerradius=4,
    )
    t.data.scatter = [
        go.Scatter(
            line={"width": 2}, marker={"size": 8, "line": {"width": 1.5, "color": "#ffffff"}}
        )
    ]
    t.data.heatmap = [go.Heatmap(xgap=2, ygap=2)]
    return t


pio.templates["skytrace"] = _template()
pio.templates.default = "skytrace"

CSS = """
<style>
.block-container {padding-top: 2.2rem; padding-bottom: 3rem; max-width: 1480px;}
.sky-eyebrow {font-size: .76rem; letter-spacing: .06em; text-transform: uppercase;
  color: #666666; font-weight: 600; margin-bottom: .1rem;}
.sky-title {font-size: 2rem; font-weight: 700; color: #191919; line-height: 1.2;}
.sky-takeaway {font-size: 1.06rem; color: #3d3d3d; line-height: 1.45; max-width: 1000px;
  margin: .45rem 0 .55rem; padding: .05rem 0 .05rem .75rem; border-left: 3px solid #257de0;}
.sky-takeaway b {color: #191919;}
.sky-flow {display: flex; align-items: stretch; gap: .3rem; flex-wrap: wrap; margin: .3rem 0 .9rem;}
.sky-step {flex: 1 1 0; min-width: 140px; background: #ffffff; border-radius: 12px;
  border: 1px solid rgba(11,11,11,.09); border-top: 4px solid var(--c);
  box-shadow: 0 1px 3px rgba(16,24,40,.05); padding: .65rem .85rem .6rem;}
.sky-step .v {font-size: 1.6rem; font-weight: 700; color: #191919; line-height: 1.15;}
.sky-step .l {font-size: .86rem; font-weight: 600; color: #444444; margin-top: .1rem;}
.sky-step .s {font-size: .78rem; color: #666666;}
.sky-arrow {align-self: center; color: #9aa3ad; font-size: 1.25rem;}
.sky-chip {display: inline-block; font-size: .78rem; color: #444444; background: #f1f4f8;
  border-radius: 999px; padding: .15rem .6rem; margin: .15rem .3rem .15rem 0;}
[class*="st-key-card_"], [class*="st-key-kpi_"] {
  background: #ffffff; border: 1px solid rgba(11,11,11,.09); border-radius: 14px;
  box-shadow: 0 1px 3px rgba(16,24,40,.05);}
[class*="st-key-card_"] {padding: 1rem 1.1rem 1rem;}
[class*="st-key-kpi_"] {padding: .85rem 1rem .6rem; min-height: 128px;}
.sky-card-title {font-size: 1.02rem; font-weight: 650; color: #191919; line-height: 1.3;}
.sky-card-sub {font-size: .86rem; color: #666666; margin-top: .15rem; line-height: 1.35;}
.sky-kpi-label {font-size: .86rem; color: #444444; font-weight: 600;}
.sky-kpi-value {font-size: 1.95rem; font-weight: 700; color: #191919; line-height: 1.15; margin-top: .15rem;}
.sky-kpi-sub {font-size: .82rem; color: #666666; margin-top: .1rem;}
.sky-note {font-size: .82rem; color: #666666;}
[data-testid="stExpander"] details {border: none; border-top: 1px solid #ececec; border-radius: 0;}
[data-testid="stExpander"] summary {padding-left: 0; font-size: .84rem; color: #666666;}
[data-testid="stSidebarNav"] [data-testid="stNavSectionHeader"] {
  font-size: .72rem; letter-spacing: .07em; text-transform: uppercase; color: #666666; font-weight: 700;}
</style>
"""


def apply_theme() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


# ------------------------------------------------------------------ formatting


def fmt_shift(shift_ft: float) -> str:
    """+4,000 ft / −2,000 ft."""
    s = int(shift_ft)
    return f"{'+' if s > 0 else '−' if s < 0 else ''}{abs(s):,} ft"


def signed(x: float, unit: str, digits: int = 0) -> str:
    sign = "+" if x > 0 else "−" if x < 0 else ""
    return f"{sign}{abs(x):,.{digits}f} {unit}"


def band_label(band_ft: float) -> str:
    return f"{band_ft / 1000:.0f}–{(band_ft + 2000) / 1000:.0f}k ft"


def cell_label(cell: str) -> str:
    """'36,-81' (1° cell: lat,lon) -> '36°N 81°W'."""
    try:
        lat, lon = (int(float(x)) for x in str(cell).split(","))
    except ValueError:
        return str(cell)
    return f"{abs(lat)}°{'N' if lat >= 0 else 'S'} {abs(lon)}°{'W' if lon < 0 else 'E'}"


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")[:40]


AIRLINES = {
    "AA": "American",
    "AS": "Alaska",
    "B6": "JetBlue",
    "DL": "Delta",
    "F9": "Frontier",
    "G4": "Allegiant",
    "HA": "Hawaiian",
    "MQ": "Envoy",
    "NK": "Spirit",
    "OH": "PSA",
    "OO": "SkyWest",
    "UA": "United",
    "WN": "Southwest",
    "YX": "Republic",
    "9E": "Endeavor",
}


def airline_name(code) -> str:
    if code is None or (isinstance(code, float) and np.isnan(code)) or pd.isna(code):
        return "Unknown"
    return f"{AIRLINES.get(code, code)} ({code})"


# ------------------------------------------------------------------ components


def page_header(title: str):
    """Scope line and page title. Returns the slot for the page's one-line takeaway,
    which pages fill once their filters are read and the numbers computed."""
    st.markdown(
        f'<div class="sky-eyebrow">SkyTrace · {SCOPE}</div>'
        f'<div class="sky-title" role="heading" aria-level="1">{title}</div>',
        unsafe_allow_html=True,
    )
    return st.empty()


def takeaway(slot, html: str) -> None:
    """The page's main finding in one sentence, numbers in bold."""
    if html:
        slot.markdown(f'<div class="sky-takeaway">{html}</div>', unsafe_allow_html=True)


def flow(steps: list[tuple[str, str, str]]) -> None:
    """A row of (value, label, note) steps joined by arrows, darkening left to right."""
    ramp = SEQUENTIAL[1:] if len(steps) <= len(SEQUENTIAL) - 1 else SEQUENTIAL
    parts = []
    for i, (value, label, note) in enumerate(steps):
        color = ramp[round(i * (len(ramp) - 1) / max(len(steps) - 1, 1))]
        if i:
            parts.append('<div class="sky-arrow">→</div>')
        parts.append(
            f'<div class="sky-step" style="--c:{color}"><div class="v">{value}</div>'
            f'<div class="l">{label}</div><div class="s">{note or "&nbsp;"}</div></div>'
        )
    st.markdown(f'<div class="sky-flow">{"".join(parts)}</div>', unsafe_allow_html=True)


def chips(items: list[str]) -> None:
    st.markdown(
        "".join(f'<span class="sky-chip">{x}</span>' for x in items), unsafe_allow_html=True
    )


@contextmanager
def card(title: str, subtitle: str | None = None, key: str | None = None):
    """A white chart card with a question as its title."""
    box = st.container(key=f"card_{key or _slug(title)}")
    with box:
        sub = f'<div class="sky-card-sub">{subtitle}</div>' if subtitle else ""
        st.markdown(f'<div class="sky-card-title">{title}</div>{sub}', unsafe_allow_html=True)
        yield box


def kpi(
    column, label: str, value: str, sub: str = "", help: str | None = None, key: str | None = None
) -> None:
    """A headline-number tile."""
    with column.container(key=f"kpi_{key or _slug(label)}"):
        tip = f' title="{help}"' if help else ""
        st.markdown(
            f'<div class="sky-kpi-label"{tip}>{label}</div>'
            f'<div class="sky-kpi-value">{value}</div>'
            f'<div class="sky-kpi-sub">{sub or "&nbsp;"}</div>',
            unsafe_allow_html=True,
        )


def kpi_row(items: list[dict]) -> None:
    cols = st.columns(len(items), gap="small")
    for i, (col, item) in enumerate(zip(cols, items)):
        kpi(col, **{"key": f"{i}-{_slug(item['label'])}", **item})


def show(
    fig: go.Figure, height: int = 320, *, is_map: bool = False, key: str | None = None
) -> None:
    fig.update_layout(height=height)
    st.plotly_chart(
        fig,
        theme=None,
        key=key,
        config={"displayModeBar": False, "scrollZoom": is_map, "responsive": True},
    )


def data_table(df: pd.DataFrame, label: str = "Show the data", **kwargs) -> None:
    """The table view behind a chart, collapsed under it."""
    with st.expander(label):
        st.dataframe(df, hide_index=True, **kwargs)


def day_filter(key: str) -> str | None:
    """One row of day buttons; returns 'YYYY-MM-DD' or None for the whole week."""
    labels = {"week": "Whole week", **DAY_LABELS}
    choice = st.segmented_control(
        "Day (UTC)",
        list(labels),
        default="week",
        format_func=labels.get,
        key=key,
    )
    return None if choice in (None, "week") else choice


def on_day(df: pd.DataFrame, day: str | None, column: str = "day") -> pd.DataFrame:
    return df if day is None else df[df[column] == day]


def missing(what: str, command: str) -> None:
    st.info(f"No {what} yet. Run `{command}`, then reload this page.", icon=":material/info:")


# ------------------------------------------------------------------ data


def has_results() -> bool:
    return (R / "flight_screening").exists() and (R / "daily.csv").exists()


@st.cache_data(show_spinner=False)
def daily() -> pd.DataFrame:
    d = pd.read_csv(R / "daily.csv", dtype={"day": str})
    d["label"] = d.day.map(DAY_LABELS).fillna(d.day)
    return d


@st.cache_data(show_spinner=False)
def conditions() -> pd.DataFrame:
    c = pd.read_parquet(R / "conditions")
    c["day"] = c.day.astype(str)
    return c


@st.cache_data(show_spinner="Loading flights…")
def flights() -> pd.DataFrame:
    """One row per flight segment: screening totals, airline and route, aircraft type."""
    s = pd.read_parquet(R / "flight_screening")
    s["day"] = s.first_utc.dt.strftime("%Y-%m-%d")
    s["minutes"] = (s.last_utc - s.first_utc).dt.total_seconds() / 60
    s["pcr_minutes"] = s.pcr_seconds / 60
    s["icao24"] = s.flight_id.str.split("_").str[0]
    if (R / "flight_routes").exists():
        r = pd.read_parquet(
            R / "flight_routes",
            columns=["flight_id", "origin", "destination", "airline", "flight_number"],
        )
        s = s.merge(r, on="flight_id", how="left")
    else:
        for col in ("origin", "destination", "airline", "flight_number"):
            s[col] = pd.NA
    types = R / "aircraft_types.csv"
    if types.exists():
        t = pd.read_csv(types, usecols=["icao24", "typecode"], dtype=str)
        s = s.merge(t.drop_duplicates("icao24"), on="icao24", how="left")
    else:
        s["typecode"] = pd.NA
    number = s.flight_number.astype("Int64").astype("string")
    s["flight_label"] = s.airline.astype("string") + " " + number
    s["route"] = s.origin.astype("string") + " → " + s.destination.astype("string")
    s["airline_name"] = s.airline.map(airline_name)
    return s


@st.cache_data(show_spinner="Loading CoCiP results…")
def cocip() -> tuple[pd.DataFrame, pd.DataFrame, str] | None:
    """(baseline per flight, altitude-shift rows, source) or None when no model run exists.

    Prefers jobs/run_cocip.py (every candidate flight); falls back to the smaller
    jobs/run_models.py sample.
    """
    path, source = R / "cocip_flight.csv", "run_cocip"
    if not path.exists():
        path, source = R / "altitude_scenarios.csv", "run_models"
        if not path.exists():
            return None
    c = pd.read_csv(path)
    if "error" in c:
        c = c[c.error.isna()]
    c = c.drop(columns=[x for x in ("origin", "destination") if x in c])
    meta = flights()[
        [
            "flight_id",
            "day",
            "airline",
            "airline_name",
            "flight_label",
            "route",
            "origin",
            "destination",
        ]
    ]
    c = c.merge(meta, on="flight_id", how="left")
    c["ef_TJ"] = c.energy_forcing_J / 1e12
    c["avoided_TJ"] = c.avoided_ef_J / 1e12
    if "extra_co2_kg" not in c:
        c["extra_co2_kg"] = KG_CO2_PER_KG_FUEL * c.extra_fuel_kg
    c["aircraft"] = c.modeled_type.astype("string") + np.where(c.type_imputed.astype(bool), "*", "")
    base = c[c.shift_ft == 0].copy()
    shifts = c[c.shift_ft != 0].copy()
    shifts["shift_label"] = shifts.shift_ft.map(fmt_shift)
    return base, shifts, source


def shift_summary(base: pd.DataFrame, shifts: pd.DataFrame) -> pd.DataFrame:
    """Per altitude change: flights, share of their baseline warming avoided, fuel and CO₂
    change."""
    ef = base.set_index("flight_id").ef_TJ
    rows = []
    for shift, g in shifts.groupby("shift_ft"):
        baseline = float(ef.reindex(g.flight_id).sum())
        rows.append(
            {
                "shift_ft": int(shift),
                "change": fmt_shift(shift),
                "flights": g.flight_id.nunique(),
                "baseline_TJ": baseline,
                "avoided_TJ": g.avoided_TJ.sum(),
                "pct_avoided": 100 * g.avoided_TJ.sum() / baseline if baseline else np.nan,
                "median_extra_fuel_kg": g.extra_fuel_kg.median(),
                "total_extra_fuel_kg": g.extra_fuel_kg.sum(),
                "median_extra_co2_kg": g.extra_co2_kg.median(),
                "total_extra_co2_kg": g.extra_co2_kg.sum(),
            }
        )
    columns = [
        "shift_ft",
        "change",
        "flights",
        "baseline_TJ",
        "avoided_TJ",
        "pct_avoided",
        "median_extra_fuel_kg",
        "total_extra_fuel_kg",
        "median_extra_co2_kg",
        "total_extra_co2_kg",
    ]
    out = pd.DataFrame(rows, columns=columns)
    return out.sort_values("shift_ft", ascending=False).reset_index(drop=True)


def best_shift(shifts: pd.DataFrame) -> pd.DataFrame:
    """Per flight, the altitude change that avoids the most warming."""
    if shifts.empty:
        return shifts.assign(best_change=pd.Series(dtype=str))
    best = shifts.loc[shifts.groupby("flight_id").avoided_TJ.idxmax()].copy()
    best["best_change"] = best.shift_ft.map(fmt_shift)
    return best[["flight_id", "best_change", "avoided_TJ", "extra_fuel_kg", "extra_co2_kg"]]


def top_share(ef: pd.Series, fraction: float = 0.1) -> float:
    """Share of all warming (positive EF) from the top `fraction` of flights by EF."""
    warming = ef.clip(lower=0).sort_values(ascending=False)
    if warming.sum() <= 0:
        return float("nan")
    k = max(1, round(len(ef) * fraction))
    return 100 * warming.head(k).sum() / warming.sum()


@st.cache_data(show_spinner="Loading CoCiP waypoints…")
def cocip_track() -> pd.DataFrame:
    """Baseline CoCiP waypoints (one per modelled minute)."""
    path = R / "cocip_waypoint"
    if not path.exists():
        return pd.DataFrame(
            columns=["flight_id", "time", "longitude", "latitude", "altitude_ft", "ef_TJ"]
        )
    w = pd.read_parquet(
        path,
        columns=[
            "flight_id",
            "time",
            "longitude",
            "latitude",
            "altitude_ft",
            "ef_j",
            "error",
            "shift_ft",
        ],
    )
    w = w[(w.shift_ft.astype(int) == 0) & w.error.isna()].drop(columns=["error", "shift_ft"])
    w["ef_TJ"] = w.ef_j / 1e12
    return w.drop(columns="ef_j").reset_index(drop=True)


def solar_time_h(time_utc: pd.Series, lon) -> np.ndarray:
    """Local mean solar time in hours: UTC plus longitude / 15. The equation of time
    (under 20 minutes) is ignored."""
    t = pd.to_datetime(time_utc)
    hours = (t - t.dt.normalize()).dt.total_seconds().to_numpy() / 3600
    return (hours + np.asarray(lon, dtype=float) / 15) % 24


def solar_elevation_deg(time_utc: pd.Series, lat, lon) -> np.ndarray:
    """Approximate solar elevation: declination from the day of year, hour angle from
    `solar_time_h`. Good to about a degree, enough to tell day from night."""
    t = pd.to_datetime(time_utc)
    decl = np.radians(-23.44 * np.cos(np.radians(360 / 365 * (t.dt.day_of_year.to_numpy() + 10))))
    phi = np.radians(np.asarray(lat, dtype=float))
    hour_angle = np.radians(15 * (solar_time_h(t, lon) - 12))
    s = np.sin(phi) * np.sin(decl) + np.cos(phi) * np.cos(decl) * np.cos(hour_angle)
    return np.degrees(np.arcsin(np.clip(s, -1, 1)))


@st.cache_data(show_spinner="Placing contrails in day and night…")
def contrail_sun() -> pd.DataFrame:
    """Baseline CoCiP waypoints with the local solar hour each contrail formed and whether
    the sun was up then. Waypoints without a persistent contrail have `ef_TJ` 0."""
    w = cocip_track()
    w = w.assign(ef_TJ=w.ef_TJ.fillna(0.0))
    w["solar_hour"] = np.floor(solar_time_h(w.time, w.longitude)).astype(int)
    w["daylight"] = solar_elevation_deg(w.time, w.latitude, w.longitude) > 0
    return w


@st.cache_data(show_spinner="Counting contrail-prone positions at every altitude…")
def shift_exposure() -> pd.DataFrame:
    """Per day and altitude change (0 = flown): positions and how many were contrail-prone.

    Every altitude is counted over the same positions: those screened at all of them. A
    shifted altitude outside the FL280–FL410 band gets no flag, so with ±4,000 ft this
    keeps positions flown at 32,000–37,000 ft."""
    data = ds.dataset(R / "waypoints", format="parquet", partitioning="hive")
    shifts = [s for s in sorted({0, *SHIFTS}) if flag_column(s) in data.schema.names]
    cols = [flag_column(s) for s in shifts]
    t = data.to_table(columns=[*cols, "date"]).to_pandas().dropna(subset=cols)
    prone = t[cols].gt(0)
    prone["day"] = t.date.astype(str)
    rows = [
        {"day": day, "shift_ft": s, "positions": len(g), "prone": int(g[c].sum())}
        for day, g in prone.groupby("day")
        for s, c in zip(shifts, cols, strict=True)
    ]
    return pd.DataFrame(rows, columns=["day", "shift_ft", "positions", "prone"])


@st.cache_data(show_spinner="Gridding contrail-prone positions…")
def condition_cells(res: float = 0.5) -> pd.DataFrame:
    """Positions with weather and in contrail-prone air, per day and `res`° cell."""
    t = (
        ds.dataset(R / "waypoints", format="parquet", partitioning="hive")
        .to_table(columns=["lat", "lon", "pcr_0", "date"])
        .to_pandas()
    )
    t["lat_c"] = np.floor(t.lat / res) * res
    t["lon_c"] = np.floor(t.lon / res) * res
    t["valid"] = t.pcr_0.notna()
    t["prone"] = t.pcr_0.fillna(0) > 0
    g = t.groupby([t.date.astype(str).rename("day"), "lat_c", "lon_c"], observed=True)[
        ["valid", "prone"]
    ]
    return g.sum().reset_index()


@st.cache_data(show_spinner="Binning humidity…")
def humidity_hist(step: int = 5, top: int = 180) -> pd.DataFrame:
    """Positions with weather per day and humidity-over-ice bin (%), and how many were
    contrail-prone. Humidity above `top` falls in the last bin."""
    t = (
        ds.dataset(R / "waypoints", format="parquet", partitioning="hive")
        .to_table(columns=["rhi", "pcr_0", "date"])
        .to_pandas()
    )
    t = t[t.pcr_0.notna() & t.rhi.notna()]
    t["bin"] = (np.clip(100 * t.rhi, 0, top - 0.01) // step * step).astype(int)
    t["prone"] = t.pcr_0 > 0
    g = t.groupby([t.date.astype(str).rename("day"), "bin"], observed=True).prone
    return g.agg(positions="size", prone="sum").reset_index()


@st.cache_data(max_entries=64, show_spinner=False)
def track(flight_id: str, day: str) -> pd.DataFrame:
    """Every screened position of one flight segment."""
    days = [day, f"{pd.Timestamp(day) + timedelta(days=1):%Y-%m-%d}"]
    table = ds.dataset(R / "waypoints", format="parquet", partitioning="hive").to_table(
        columns=["ts", "lat", "lon", "altitude_ft", "pcr_0", "temperature_k", "rhi"],
        filter=(ds.field("flight_id") == flight_id) & ds.field("date").isin(days),
    )
    t = table.to_pandas().sort_values("ts").reset_index(drop=True)
    t["condition"] = np.where(
        t.pcr_0.isna(), "No weather", np.where(t.pcr_0 > 0, "Contrail-prone", "Not contrail-prone")
    )
    return t


def _json(name: str):
    path = R / name
    return json.loads(path.read_text()) if path.exists() else None


@st.cache_data(show_spinner=False)
def flights_report():
    return _json("flights_report.json")


@st.cache_data(show_spinner=False)
def routes_report():
    return _json("routes_report.json")


@st.cache_data(show_spinner=False)
def cocip_run():
    return _json("cocip_run.json")


@st.cache_data(show_spinner=False)
def benchmarks() -> pd.DataFrame | None:
    path = R / "spark_benchmarks.csv"
    return pd.read_csv(path) if path.exists() else None


@st.cache_data(show_spinner=False)
def pilot() -> pd.DataFrame | None:
    path = R / "pilot.csv"
    return pd.read_csv(path) if path.exists() else None


def stream_progress(live: bool = False) -> list[dict]:
    path = PATHS.stream / "live" / "progress.json" if live else R / "stream_progress.json"
    return json.loads(path.read_text()) if path.exists() else []


# ------------------------------------------------------------------ shared charts


def region_outline() -> go.Scattermap:
    la0, la1, lo0, lo1 = REGION_BOX
    return go.Scattermap(
        lat=[la0, la0, la1, la1, la0],
        lon=[lo0, lo1, lo1, lo0, lo0],
        mode="lines",
        line={"width": 1.5, "color": INK2},
        name="Study region",
        hoverinfo="skip",
    )


def _merc(lat: float) -> float:
    return float(np.log(np.tan(np.pi / 4 + np.radians(lat) / 2)))


def map_layout(fig: go.Figure, height: int) -> go.Figure:
    """Fit the study region to the map's height and keep the view near it.

    The area outside the region is dimmed, and panning or zooming out stops a little
    past the region (wide enough that the whole region still fits in a wide card).
    """
    la0, la1, lo0, lo1 = REGION_BOX
    dims = [
        go.Scattermap(
            lon=[w, e, e, w, w],
            lat=[s, s, n, n, s],
            mode="lines",
            fill="toself",
            fillcolor="rgba(244,246,249,0.7)",
            line={"width": 0},
            hoverinfo="skip",
            showlegend=False,
        )
        for w, e, s, n in [
            (lo0 - 40, lo0, la0 - 25, la1 + 25),
            (lo1, lo1 + 40, la0 - 25, la1 + 25),
            (lo0, lo1, la1, la1 + 25),
            (lo0, lo1, la0 - 25, la0),
        ]
    ]
    fig.add_traces(dims)
    fig.data = fig.data[-len(dims) :] + fig.data[: -len(dims)]  # dimming underneath
    span = (_merc(la1) - _merc(la0)) * 1.1
    fig.update_layout(
        map={
            "style": "carto-positron",
            "center": {"lat": (la0 + la1) / 2, "lon": (lo0 + lo1) / 2},
            "zoom": float(np.log2(height * 2 * np.pi / (512 * span))),
            "bounds": {
                "west": lo0 - 10,
                "east": lo1 + 10,
                "south": la0 - 1.5,
                "north": la1 + 1.5,
            },
        },
        margin={"l": 0, "r": 0, "t": 0, "b": 0},
        legend={
            "x": 0.01,
            "y": 0.99,
            "xanchor": "left",
            "yanchor": "top",
            "bgcolor": "rgba(255,255,255,.85)",
        },
    )
    return fig


def ef_map(w: pd.DataFrame, height: int) -> go.Figure:
    """Modelled waypoints: gray where no persistent contrail, else blue (cooling) to red (warming)."""
    has_contrail = w.ef_TJ.notna() & (w.ef_TJ != 0)
    zero = w[~has_contrail]
    contrail = w[has_contrail]
    contrail = contrail.loc[contrail.ef_TJ.abs().sort_values().index]  # strongest on top
    limit = float(np.nanquantile(contrail.ef_TJ.abs(), 0.95)) if len(contrail) else 1.0
    text = [
        f"<b>{fid}</b><br>{t:%b %d %H:%M} UTC · {alt:,.0f} ft<br>Contrail warming {ef:+.2f} TJ"
        for fid, t, alt, ef in zip(
            contrail.flight_id, contrail.time, contrail.altitude_ft, contrail.ef_TJ
        )
    ]
    fig = go.Figure()
    fig.add_trace(
        go.Scattermap(
            lat=zero.latitude,
            lon=zero.longitude,
            mode="markers",
            marker={"size": 4, "color": MUTED},
            name="No persistent contrail",
            hoverinfo="skip",
        )
    )
    fig.add_trace(
        go.Scattermap(
            lat=contrail.latitude,
            lon=contrail.longitude,
            mode="markers",
            marker={
                "size": 6,
                "color": contrail.ef_TJ,
                "colorscale": DIVERGING,
                "cmin": -limit,
                "cmax": limit,
                "colorbar": {
                    "title": {"text": "Warming (TJ)", "font": {"color": INK2, "size": 12}},
                    "thickness": 10,
                    "outlinewidth": 0,
                    "tickfont": {"color": INK2, "size": 11},
                    "x": 1.0,
                    "xanchor": "right",
                    "len": 0.8,
                    "bgcolor": "rgba(255,255,255,.85)",
                },
            },
            name="Persistent contrail",
            text=text,
            hovertemplate="%{text}<extra></extra>",
        )
    )
    fig.add_trace(region_outline())
    fig.update_layout(showlegend=False)  # the card subtitle and colour bar explain the marks
    return map_layout(fig, height)


def shift_dumbbell(summary: pd.DataFrame) -> go.Figure:
    """Before -> after: the rerun flights' warming at their recorded altitude and shifted."""
    o = summary.sort_values("shift_ft")  # bottom -> top
    after = o.baseline_TJ - o.avoided_TJ
    xs, ys = [], []
    for b, a, ch in zip(o.baseline_TJ, after, o.change, strict=True):
        xs += [a, b, None]
        ys += [ch, ch, None]
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(x=xs, y=ys, mode="lines", line={"color": MUTED, "width": 5}, hoverinfo="skip")
    )
    fig.add_trace(
        go.Scatter(
            x=o.baseline_TJ,
            y=o.change,
            mode="markers+text",
            name="Recorded altitude",
            marker={"color": "#9aa3ad", "size": 12},
            text=[f"  −{p:.0f}%" if p >= 0 else f"  +{-p:.0f}%" for p in o.pct_avoided],
            textposition="middle right",
            textfont={"color": INK, "size": 13},
            hovertemplate="%{x:,.0f} TJ at the recorded altitude<extra></extra>",
        )
    )
    fig.add_trace(
        go.Scatter(
            x=after,
            y=o.change,
            mode="markers",
            name="Shifted",
            marker={"color": BLUE, "size": 12},
            customdata=np.column_stack(
                [o.pct_avoided, o.median_extra_fuel_kg, o.median_extra_co2_kg, o.flights]
            ),
            hovertemplate=(
                "<b>%{y}</b>: %{x:,.0f} TJ<br>%{customdata[0]:.0f}% avoided"
                "<br>%{customdata[1]:+.0f} kg fuel · %{customdata[2]:+.0f} kg CO₂ per flight"
                " (median)<br>%{customdata[3]} flights<extra></extra>"
            ),
        )
    )
    hi = float(o.baseline_TJ.max()) if len(o) else 1.0
    lo = min(0.0, float(after.min())) if len(o) else 0.0
    fig.update_xaxes(title="Warming (TJ)", range=[lo, hi * 1.28])
    fig.update_yaxes(categoryorder="array", categoryarray=list(o.change), showline=False)
    fig.update_layout(legend={"traceorder": "normal"})
    fig.data[0].showlegend = False
    return fig
