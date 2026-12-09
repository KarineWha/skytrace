"""Flight explorer: one flight's track, the air it flew through, and its contrail warming."""

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import ui

lead = ui.page_header("Flight explorer")

fl = ui.flights().set_index("flight_id")
model = ui.cocip()
base = model[0].set_index("flight_id") if model else pd.DataFrame(columns=["ef_TJ"])


def name_of(r) -> str:
    return r.flight_label if pd.notna(r.flight_label) else f"Aircraft {r.icao24}"


def route_of(r) -> str:
    return r.route if pd.notna(r.route) else "route unknown"


c1, c2 = st.columns([1, 3], gap="medium")
with c1:
    modes = ["Modelled with CoCiP", "Any flight in contrail-prone air"]
    mode = st.radio("Choose from", modes if model else modes[1:], key="flight_mode")
if mode == "Modelled with CoCiP":
    ids = base.sort_values("ef_TJ", ascending=False).index.tolist()

    def describe(fid):
        r = fl.loc[fid]
        return f"{name_of(r)} · {route_of(r)} · {base.loc[fid, 'ef_TJ']:+,.0f} TJ"
else:
    ids = fl[fl.pcr_seconds >= 60].sort_values("pcr_seconds", ascending=False).index.tolist()

    def describe(fid):
        r = fl.loc[fid]
        return f"{name_of(r)} · {route_of(r)} · {r.pcr_minutes:,.0f} min contrail-prone"


with c2:
    fid = st.selectbox(
        f"Flight ({len(ids):,}, most {'warming' if mode.startswith('Modelled') else 'exposed'} first)",
        ids,
        format_func=describe,
        key=f"flight_{mode}",
    )

if fid is None:
    st.stop()
row = fl.loc[fid]
t = ui.track(fid, row.day)
modelled = fid in base.index
b = base.loc[fid] if modelled else None
s = model[1] if model else pd.DataFrame(columns=["flight_id", "shift_ft", "avoided_TJ"])
s = s[s.flight_id == fid].sort_values("shift_ft", ascending=False)

# ------------------------------------------------------------------ takeaway + numbers
route = f" ({row.route})" if pd.notna(row.route) else ""
text = f"<b>{name_of(row)}</b>{route} spent <b>{row.pcr_minutes:,.0f} min</b> in contrail-prone air"
if not modelled:
    text += " (not modelled with CoCiP)."
elif b.ef_TJ >= 0:
    text += f"; its contrail caused <b>{b.ef_TJ:,.0f} TJ</b> of warming."
    if len(s) and b.ef_TJ > 0:
        best = s.loc[s.avoided_TJ.idxmax()]
        way = "higher" if best.shift_ft > 0 else "lower"
        text += (
            f" Flying <b>{abs(best.shift_ft):,} ft {way}</b> would have avoided "
            f"<b>{100 * best.avoided_TJ / b.ef_TJ:.0f}%</b> of it."
        )
else:
    text += f"; its contrail had a net cooling effect (<b>{b.ef_TJ:,.0f} TJ</b>)."
ui.takeaway(lead, text)

ui.kpi_row(
    [
        {
            "label": "Flight",
            "value": row.flight_label if pd.notna(row.flight_label) else "Unmatched",
            "sub": ui.airline_name(row.airline)
            if pd.notna(row.airline)
            else f"Aircraft {row.icao24}",
        },
        {
            "label": "Route",
            "value": row.route if pd.notna(row.route) else "—",
            "sub": row.typecode if pd.notna(row.typecode) else "type unknown",
        },
        {
            "label": "Contrail-prone time",
            "value": f"{row.pcr_minutes:,.0f} min",
            "sub": f"of {row.valid_seconds / 60:,.0f} min with weather",
        },
        {
            "label": "Contrail warming",
            "value": f"{b.ef_TJ:+,.1f} TJ" if modelled else "—",
            "sub": f"{b.minutes:.0f}-min section" if modelled else "not modelled",
        },
        {
            "label": "Fuel burned",
            "value": f"{b.fuel_kg:,.0f} kg" if modelled else "—",
            "sub": "section · Poll–Schumann" if modelled else "",
        },
    ]
)

# ------------------------------------------------------------------ track + profile
H = 420
left, right = st.columns(2, gap="medium")
with left, ui.card("Where did it fly?"):
    fig = go.Figure()
    fig.add_trace(
        go.Scattermap(
            lat=t.lat,
            lon=t.lon,
            mode="lines",
            line={"width": 1.5, "color": ui.AXIS},
            hoverinfo="skip",
            showlegend=False,
        )
    )
    for name, color in ui.CONDITION_COLORS.items():
        p = t[t.condition == name]
        if len(p):
            fig.add_trace(
                go.Scattermap(
                    lat=p.lat,
                    lon=p.lon,
                    mode="markers",
                    marker={"size": 8, "color": color},
                    name=name,
                    text=[
                        f"{ts:%H:%M} UTC · {alt:,.0f} ft"
                        for ts, alt in zip(p.ts, p.altitude_ft, strict=True)
                    ],
                    hovertemplate=f"%{{text}}<br>{name}<extra></extra>",
                )
            )
    fig.add_trace(ui.region_outline())
    ui.map_layout(fig, H)
    ui.show(fig, H, is_map=True)

with right, ui.card("At what altitude, in what air?", "Hover for temperature and humidity"):
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=t.ts,
            y=t.altitude_ft,
            mode="lines",
            line={"color": ui.AXIS, "width": 2},
            hoverinfo="skip",
            showlegend=False,
        )
    )
    for name, color in ui.CONDITION_COLORS.items():
        p = t[t.condition == name]
        if len(p):
            fig.add_trace(
                go.Scatter(
                    x=p.ts,
                    y=p.altitude_ft,
                    mode="markers",
                    name=name,
                    marker={"color": color, "size": 8},
                    customdata=np.column_stack([p.temperature_k - 273.15, 100 * p.rhi]),
                    hovertemplate="%{x|%H:%M} UTC · %{y:,.0f} ft<br>"
                    + name
                    + "<br>%{customdata[0]:.0f} °C · humidity over ice %{customdata[1]:.0f}%"
                    "<extra></extra>",
                )
            )
    # A level cruise would otherwise fill the axis with ±100 ft of reporting noise.
    lo, hi = float(t.altitude_ft.min()), float(t.altitude_ft.max())
    if hi - lo < 5000:
        mid = (lo + hi) / 2
        fig.update_yaxes(range=[mid - 2500, mid + 2500])
    fig.update_yaxes(title="Altitude (ft)", tickformat=",")
    fig.update_xaxes(title="Time (UTC)", tickformat="%H:%M")
    ui.show(fig, H)
    ui.data_table(
        t.assign(temperature_c=t.temperature_k - 273.15, rhi_pct=100 * t.rhi)[
            ["ts", "lat", "lon", "altitude_ft", "condition", "temperature_c", "rhi_pct"]
        ].rename(
            columns={
                "ts": "Time (UTC)",
                "lat": "Latitude",
                "lon": "Longitude",
                "altitude_ft": "Altitude (ft)",
                "condition": "Air",
                "temperature_c": "Temperature (°C)",
                "rhi_pct": "Humidity over ice (%)",
            }
        ),
        "Show every position",
        column_config={
            "Temperature (°C)": st.column_config.NumberColumn(format="%.1f"),
            "Humidity over ice (%)": st.column_config.NumberColumn(format="%.0f"),
        },
    )

# ------------------------------------------------------------------ warming + other altitudes
if modelled:
    l2, r2 = st.columns([3, 2], gap="medium")
    with l2, ui.card("How much warming did each minute cause?", "Energy forcing per minute (TJ)"):
        w = ui.cocip_track()
        w = w[w.flight_id == fid].sort_values("time")
        fig = go.Figure()
        fig.add_trace(
            go.Scatter(
                x=w.time,
                y=w.ef_TJ.clip(lower=0),
                name="Warming",
                mode="lines",
                line={"color": ui.WARM, "width": 1.5, "shape": "hv"},
                fill="tozeroy",
                fillcolor="rgba(212,61,62,0.35)",
                customdata=np.column_stack([w.ef_TJ, w.altitude_ft]),
                hovertemplate="%{x|%H:%M} UTC · %{customdata[1]:,.0f} ft"
                "<br>%{customdata[0]:+.2f} TJ<extra></extra>",
            )
        )
        if (w.ef_TJ < 0).any():
            fig.add_trace(
                go.Scatter(
                    x=w.time,
                    y=w.ef_TJ.clip(upper=0),
                    name="Cooling",
                    mode="lines",
                    line={"color": ui.COOL, "width": 1.5, "shape": "hv"},
                    fill="tozeroy",
                    fillcolor="rgba(35,112,205,0.35)",
                    hoverinfo="skip",
                )
            )
        fig.update_yaxes(title="TJ", zeroline=True, zerolinecolor=ui.AXIS)
        fig.update_xaxes(title="Time (UTC)", tickformat="%H:%M")
        fig.update_layout(showlegend=bool((w.ef_TJ < 0).any()))
        ui.show(fig, 320)

    with r2, ui.card("Would another altitude have helped?"):
        if len(s):
            view = pd.DataFrame(
                {
                    "Change": s.shift_label,
                    "Warming (TJ)": s.ef_TJ,
                    "Avoided (%)": 100 * s.avoided_TJ / b.ef_TJ if b.ef_TJ else np.nan,
                    "Extra fuel (kg)": s.extra_fuel_kg,
                    "Extra CO₂ (kg)": s.extra_co2_kg,
                }
            )
            st.dataframe(
                view,
                hide_index=True,
                column_config={
                    "Warming (TJ)": st.column_config.NumberColumn(format="%+.1f"),
                    "Avoided (%)": st.column_config.NumberColumn(format="%.0f"),
                    "Extra fuel (kg)": st.column_config.NumberColumn(format="%+.0f"),
                    "Extra CO₂ (kg)": st.column_config.NumberColumn(format="%+.0f"),
                },
            )
            run = set(s.shift_ft.astype(int))
            left_out = [ui.fmt_shift(x) for x in ui.SHIFTS if x not in run]
            if left_out:
                st.caption(f"Not run: {', '.join(left_out)} (outside FL280–FL410).")
        else:
            st.caption("Only the top 10% of flights by warming were rerun at other altitudes.")
