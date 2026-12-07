"""Routes and airlines: who flies through contrail-prone air, and whose contrails warm most."""

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import ui
from plotly.colors import sample_colorscale

lead = ui.page_header("Routes and airlines")

fl = ui.flights()
f1, f2, f3 = st.columns([3, 1, 1], gap="small")
with f1:
    day = ui.day_filter("routes_day")
matched_all = fl[fl.airline.notna()]
with f2:
    airline = st.selectbox(
        "Airline",
        [None, *matched_all.airline.value_counts().index],
        format_func=lambda c: "All airlines" if c is None else ui.airline_name(c),
    )
with f3:
    origin = st.selectbox(
        "Departure airport",
        [None, *sorted(matched_all.origin.dropna().unique())],
        format_func=lambda o: "All airports" if o is None else o,
    )

f = ui.on_day(fl, day)
if origin:
    f = f[f.origin == origin]
matched = f[f.airline.notna()]  # airline charts: every airline, the selected one highlighted
scope = matched[matched.airline == airline] if airline else matched
everyone = f[f.airline == airline] if airline else f  # corridors include unmatched segments

model = ui.cocip()
base = (
    ui.on_day(model[0], day)
    if model
    else pd.DataFrame(columns=["flight_id", "ef_TJ", "airline", "origin"])
)
if origin:
    base = base[base.origin == origin]
base_scope = base[base.airline == airline] if airline else base[base.airline.notna()]

a = matched.groupby("airline", as_index=False).agg(
    segments=("flight_id", "size"), pcr=("pcr_seconds", "sum"), valid=("valid_seconds", "sum")
)
a["hours"] = a.pcr / 3600
a["share"] = 100 * a.pcr / a.valid
a["airline_label"] = a.airline.map(ui.airline_name)
a = a.sort_values("hours", ascending=False).reset_index(drop=True)

r = scope.groupby("route", as_index=False).agg(
    segments=("flight_id", "size"), pcr=("pcr_seconds", "sum"), valid=("valid_seconds", "sum")
)
r["hours"] = r.pcr / 3600
r["share"] = 100 * r.pcr / r.valid
r = r.sort_values("hours", ascending=False)

# ------------------------------------------------------------------ takeaway + numbers
hours = scope.pcr_seconds.sum() / 3600
if airline:
    text = f"<b>{ui.airline_name(airline)}</b> flew <b>{hours:,.0f} h</b> in contrail-prone air"
elif len(a):
    text = (
        f"<b>{a.airline_label[0]}</b> flew the most hours in contrail-prone air "
        f"(<b>{a.hours[0]:,.0f} h</b>, {100 * a.hours[0] / max(a.hours.sum(), 1):.0f}% of the total)"
    )
else:
    text = "No airline-matched segments in this selection"
text += f"; the most exposed route was <b>{r.route.iloc[0]}</b>." if len(r) else "."
ui.takeaway(lead, text)

day_all = ui.on_day(fl, day)
ui.kpi_row(
    [
        {
            "label": "Matched to an airline",
            "value": f"{100 * day_all.airline.notna().mean():.0f}%",
            "sub": f"{day_all.airline.notna().sum():,} of {len(day_all):,} segments",
            "help": "The rest are international, cargo or private flights, not in BTS.",
        },
        {
            "label": "Contrail-prone hours",
            "value": f"{hours:,.0f} h",
            "sub": f"{len(scope):,} matched segments",
        },
        {
            "label": "Airport pairs",
            "value": f"{scope.groupby(['origin', 'destination']).ngroups:,}",
            "sub": "with a matched segment",
        },
        {
            "label": "Net contrail warming",
            "value": f"{base_scope.ef_TJ.sum():+,.0f} TJ",
            "sub": f"{len(base_scope):,} modelled flights",
        },
    ]
)

hours_format = {
    c: st.column_config.NumberColumn(format="%.1f")
    for c in ["Hours contrail-prone", "Share of flight time (%)", "Net warming (TJ)"]
}

# ------------------------------------------------------------------ airlines
c1, c2 = st.columns(2, gap="medium")
with c1, ui.card("Which airlines fly most in contrail-prone air?", "Area = hours"):
    if airline:
        colors = [ui.BLUE if x == airline else ui.MUTED for x in a.airline]
    else:
        colors = sample_colorscale(ui.SEQUENTIAL[1:], list(a.hours / max(a.hours.max(), 1e-9)))
    # An explicit white root: without one Plotly draws a dark frame around the tiles.
    root = "All airlines"
    fig = go.Figure(
        go.Treemap(
            labels=[root, *a.airline_label],
            parents=["", *[root] * len(a)],
            values=[a.hours.sum() * (1 + 1e-9), *a.hours],
            branchvalues="total",
            marker={
                "colors": ["#ffffff", *colors],
                "line": {"color": "#ffffff", "width": 2},
                "pad": {"t": 0, "l": 0, "r": 0, "b": 0},
            },
            texttemplate=["", *["<b>%{label}</b><br>%{value:,.0f} h"] * len(a)],
            customdata=np.vstack([[np.nan, a.segments.sum()], a[["share", "segments"]]]),
            hovertemplate="<b>%{label}</b><br>%{value:,.0f} h in contrail-prone air"
            "<br>%{customdata[0]:.1f}% of flight time<br>%{customdata[1]:,} segments"
            "<extra></extra>",
            tiling={"pad": 2},
            pathbar={"visible": False},
            sort=True,
        )
    )
    fig.update_layout(margin={"l": 0, "r": 0, "t": 0, "b": 0})
    ui.show(fig, 380)
    ui.data_table(
        a[["airline_label", "segments", "hours", "share"]].rename(
            columns={
                "airline_label": "Airline",
                "segments": "Segments",
                "hours": "Hours contrail-prone",
                "share": "Share of flight time (%)",
            }
        ),
        column_config=hours_format,
    )

with c2, ui.card("More exposure, more warming?", "One dot per airline · size = modelled flights"):
    m = (
        base[base.airline.notna()]
        .groupby("airline", as_index=False)
        .agg(ef=("ef_TJ", "sum"), flights=("flight_id", "size"))
        .merge(a[["airline", "airline_label", "hours"]], on="airline")
    )
    if len(m):
        size = 10 + 26 * np.sqrt(m.flights / m.flights.max())
        color = [(ui.BLUE if x == airline else ui.MUTED) if airline else ui.BLUE for x in m.airline]
        fig = go.Figure(
            go.Scatter(
                x=m.hours,
                y=m.ef,
                mode="markers+text",
                # Name the airlines that stand out; the cluster near zero is hover-only.
                text=[
                    code if h >= 0.2 * m.hours.max() or abs(e) >= 0.2 * m.ef.abs().max() else ""
                    for code, h, e in zip(m.airline, m.hours, m.ef, strict=True)
                ],
                textposition="top center",
                textfont={"color": ui.INK2, "size": 11},
                marker={"size": size, "color": color, "opacity": 0.85},
                customdata=np.column_stack([m.airline_label, m.flights]),
                hovertemplate="<b>%{customdata[0]}</b><br>%{x:,.0f} h in contrail-prone air"
                "<br>%{y:+,.0f} TJ net warming<br>%{customdata[1]} modelled flights"
                "<extra></extra>",
            )
        )
        fig.update_xaxes(title="Hours in contrail-prone air", rangemode="tozero")
        fig.update_yaxes(
            title="Net warming (TJ)", zeroline=True, zerolinecolor=ui.AXIS, zerolinewidth=1
        )
        ui.show(fig, 380)
        ui.data_table(
            m.sort_values("ef", ascending=False)[
                ["airline_label", "flights", "hours", "ef"]
            ].rename(
                columns={
                    "airline_label": "Airline",
                    "flights": "Modelled flights",
                    "hours": "Hours contrail-prone",
                    "ef": "Net warming (TJ)",
                }
            ),
            column_config=hours_format,
        )
    else:
        st.caption("No modelled flights for this selection.")

# ------------------------------------------------------------------ corridors + routes
c3, c4 = st.columns(2, gap="medium")
with (
    c3,
    ui.card("Which corridors cross the region?", "Top 25 · thicker = more contrail-prone hours"),
):
    k = everyone.groupby(["entry_cell", "exit_cell"], as_index=False).agg(
        segments=("flight_id", "size"), pcr=("pcr_seconds", "sum")
    )
    k = k[k.entry_cell != k.exit_cell]
    k["hours"] = k.pcr / 3600
    k["corridor"] = k.entry_cell.map(ui.cell_label) + " → " + k.exit_cell.map(ui.cell_label)
    k = k.sort_values("hours", ascending=False)
    top = k.head(25).copy()

    def centre(cell: str) -> tuple[float, float]:
        lat, lon = (float(x) for x in cell.split(","))
        return lat + 0.5, lon + 0.5  # 1° cells named by their south-west corner

    fig = go.Figure()
    if len(top):
        top["width"] = (
            pd.qcut(top.hours.rank(method="first"), 3, labels=[1.5, 3.5, 6.5])
            if len(top) >= 3
            else 3.5
        )
        for width, g in top.groupby("width", observed=True):
            lat, lon = [], []
            for a_cell, b_cell in zip(g.entry_cell, g.exit_cell, strict=True):
                (la0, lo0), (la1, lo1) = centre(a_cell), centre(b_cell)
                lat += [la0, la1, None]
                lon += [lo0, lo1, None]
            fig.add_trace(
                go.Scattermap(
                    lat=lat,
                    lon=lon,
                    mode="lines",
                    line={"width": float(width), "color": "rgba(37,125,224,0.7)"},
                    hoverinfo="skip",
                    showlegend=False,
                )
            )
        mids = [
            tuple((p + q) / 2 for p, q in zip(centre(e), centre(x), strict=True))
            for e, x in zip(top.entry_cell, top.exit_cell, strict=True)
        ]
        fig.add_trace(
            go.Scattermap(
                lat=[p[0] for p in mids],
                lon=[p[1] for p in mids],
                mode="markers",
                marker={"size": 7, "color": ui.BLUE},
                customdata=np.column_stack([top.corridor, top.hours, top.segments]),
                hovertemplate="<b>%{customdata[0]}</b><br>%{customdata[1]:.1f} h contrail-prone"
                "<br>%{customdata[2]} segments<extra></extra>",
                showlegend=False,
            )
        )
    fig.add_trace(ui.region_outline())
    ui.map_layout(fig, 420)
    fig.update_layout(showlegend=False)
    ui.show(fig, 420, is_map=True)
    ui.data_table(
        k[["corridor", "segments", "hours"]]
        .head(200)
        .rename(
            columns={
                "corridor": "Corridor",
                "segments": "Segments",
                "hours": "Hours contrail-prone",
            }
        ),
        column_config=hours_format,
    )

with c4, ui.card("Which routes are most exposed?", "Hours in contrail-prone air, top 12"):
    t = r.head(12).iloc[::-1]  # largest on top
    fig = go.Figure(
        go.Bar(
            y=t.route,
            x=t.hours,
            orientation="h",
            marker_color=ui.BLUE,
            text=[f"{h:,.1f} h" for h in t.hours],
            textposition="outside",
            cliponaxis=False,
            customdata=np.column_stack([t.share, t.segments]) if len(t) else None,
            hovertemplate="<b>%{y}</b><br>%{x:,.1f} h in contrail-prone air"
            "<br>%{customdata[0]:.1f}% of flight time<br>%{customdata[1]:,} segments"
            "<extra></extra>",
        )
    )
    fig.update_xaxes(
        showticklabels=False, showgrid=False, range=[0, (t.hours.max() if len(t) else 1) * 1.2]
    )
    fig.update_yaxes(showline=False, categoryorder="array", categoryarray=list(t.route))
    ui.show(fig, 420)
    ui.data_table(
        r[["route", "segments", "hours", "share"]].rename(
            columns={
                "route": "Route",
                "segments": "Segments",
                "hours": "Hours contrail-prone",
                "share": "Share of flight time (%)",
            }
        ),
        column_config=hours_format,
    )
