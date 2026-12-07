"""Data pipeline: how raw ADS-B positions became the modelled flights, and how complete
the data is."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import ui

lead = ui.page_header("Data pipeline")

rep = ui.flights_report()
routes = ui.routes_report()
run = ui.cocip_run()
if not rep:
    ui.missing("flights report", "python jobs/build_flights.py")
    st.stop()

rc = rep["row_counts"]
totals = rep["totals"]
params = rep["parameters"]
fl = ui.flights()
min_prone_s = float(ui.CFG["contrails"]["min_favorable_seconds"])
candidates = run["candidates"] if run else int((fl.pcr_seconds >= min_prone_s).sum())

text = (
    f"<b>{rc['input'] / 1e6:,.0f} M</b> raw ADS-B positions became "
    f"<b>{totals['flight_segments']:,}</b> cruise flight segments"
)
text += f"; <b>{run['modelled']:,}</b> were modelled with CoCiP." if run else "."
ui.takeaway(lead, text)

steps = [
    (f"{rc['input'] / 1e6:,.0f} M", "Raw ADS-B positions", f"{len(rep['days'])} days, worldwide"),
    (f"{totals['positions'] / 1e6:,.2f} M", "Cruise positions", "in the study region"),
    (f"{totals['flight_segments']:,}", "Flight segments", f"{totals['aircraft']:,} aircraft"),
    (
        f"{candidates:,}",
        f"≥ {min_prone_s / 60:g} min contrail-prone",
        f"{100 * candidates / totals['flight_segments']:.0f}% of segments",
    ),
]
if run:
    steps += [
        (f"{run['modelled']:,}", "Modelled with CoCiP", "steady cruise section"),
        (f"{run['scenario_flights']:,}", "Rerun at other altitudes", "top 10% by warming"),
    ]
ui.flow(steps)

# ------------------------------------------------------------------ cleaning + matching
left, right = st.columns([3, 2], gap="medium")
with left, ui.card("Where do the positions drop out?"):
    funnel = [
        ("input", "Raw positions"),
        ("has_position", "With time, position, altitude"),
        ("in_ingest_box", "Inside the ingest box"),
        ("cruise_altitude", f"At or above {params['min_altitude_m']:,} m"),
        ("after_thinning", f"One per aircraft per {params['thin_seconds']} s"),
        ("in_region", "Inside the study region"),
    ]
    funnel = [(k, label) for k, label in funnel if k in rc]
    values = [rc[k] for k, _ in funnel]
    fig = go.Figure(
        go.Funnel(
            y=[label for _, label in funnel],
            x=values,
            text=[f"{v / 1e6:,.1f} M · {100 * v / values[0]:.1f}%" for v in values],
            textinfo="text",
            # Wide bars carry their label inside; narrow ones beside them.
            textposition=["inside" if v > 0.3 * values[0] else "outside" for v in values],
            insidetextfont={"color": "#ffffff", "size": 12},
            outsidetextfont={"color": ui.INK, "size": 12},
            marker={"color": ui.BLUE},
            connector={"fillcolor": "#e6eefa", "line": {"width": 0}},
            hovertemplate="<b>%{y}</b><br>%{x:,} positions<extra></extra>",
        )
    )
    fig.update_yaxes(showline=False)
    ui.show(fig, 320)
    gap = params.get("max_gap_seconds")
    ui.chips(
        [
            f"≥ {params['min_altitude_m']:,} m",
            f"1 position per {params['thin_seconds']} s",
            *([f"new segment after a {gap / 60:.0f}-min gap"] if gap else []),
            f"ground speed ≤ {params['max_ground_speed_ms']:g} m/s",
            f"climb or descent ≤ {params['max_vertical_rate_ms']:.0f} m/s",
        ]
    )
    ui.data_table(
        pd.DataFrame({"Step": list(rc), "Positions left": list(rc.values())}),
        column_config={"Positions left": st.column_config.NumberColumn(format="localized")},
    )

with (
    right,
    ui.card("How many segments have an airline?", "Not in BTS: international, cargo, private"),
):
    if routes:
        parts = pd.DataFrame(
            {
                "Outcome": ["Matched", "Not in BTS", "Ambiguous"],
                "Segments": [routes["matched"], routes["not_in_bts"], routes["ambiguous"]],
                "Color": [ui.BLUE, ui.MUTED, ui.ORANGE],
            }
        )
        parts = parts[parts.Segments > 0]
        fig = go.Figure(
            go.Pie(
                labels=parts.Outcome,
                values=parts.Segments,
                hole=0.62,
                sort=False,
                direction="clockwise",
                marker={"colors": parts.Color, "line": {"color": "#ffffff", "width": 2}},
                textinfo="label+value",
                texttemplate="<b>%{label}</b><br>%{value:,}",
                textposition="outside",
                textfont={"color": ui.INK, "size": 12},
                hovertemplate="%{label}: %{value:,} segments (%{percent})<extra></extra>",
            )
        )
        fig.add_annotation(
            text=f"<b>{100 * routes['match_rate']:.0f}%</b><br>matched",
            showarrow=False,
            font={"color": ui.INK, "size": 18},
        )
        fig.update_layout(showlegend=False, margin={"l": 30, "r": 30, "t": 30, "b": 30})
        ui.show(fig, 320)
        airlines = (
            pd.Series(routes.get("airlines", {}), name="Segments").rename_axis("code").reset_index()
        )
        airlines["Airline"] = airlines.code.map(ui.airline_name)
        ui.data_table(airlines[["Airline", "Segments"]], "Matched segments per airline")
    else:
        ui.missing("routes report", "python jobs/build_routes.py")

# ------------------------------------------------------------------ traffic + region
c1, c2 = st.columns(2, gap="medium")
with c1, ui.card("How much traffic per day?", "Flight segments per UTC day"):
    per_day = pd.DataFrame(rep["per_day"])
    per_day["label"] = per_day.date.map(ui.DAY_LABELS).fillna(per_day.date)
    fig = go.Figure(
        go.Scatter(
            x=per_day.label,
            y=per_day.flight_segments,
            mode="lines+markers",
            line={"color": ui.BLUE, "width": 2},
            fill="tozeroy",
            fillcolor="rgba(37,125,224,0.12)",
            customdata=per_day[["positions", "aircraft"]].to_numpy(),
            hovertemplate="%{x}<br>%{y:,} segments<br>%{customdata[1]:,} aircraft · "
            "%{customdata[0]:,} positions<extra></extra>",
        )
    )
    fig.update_yaxes(tickformat=",", rangemode="tozero")
    ui.show(fig, 280)
    ui.data_table(
        per_day[["date", "aircraft", "positions", "flight_segments"]].rename(
            columns={
                "date": "Day",
                "aircraft": "Aircraft",
                "positions": "Positions",
                "flight_segments": "Segments",
            }
        ),
        column_config={
            c: st.column_config.NumberColumn(format="localized")
            for c in ["Aircraft", "Positions", "Segments"]
        },
    )

with c2:
    sel = ui._json("selection.json") or {}
    with ui.card("Why this study region?", f"Pilot score on {sel.get('pilot_date', 'day 1')}"):
        p = ui.pilot()
        if p is not None:
            p = p.sort_values("score")  # bottom -> top
            chosen = p.region == sel.get("region")
            fig = go.Figure(
                go.Bar(
                    y=p.region,
                    x=p.score,
                    orientation="h",
                    marker_color=[ui.BLUE if c else ui.MUTED for c in chosen],
                    text=["  chosen" if c else "" for c in chosen],
                    textposition="outside",
                    textfont={"color": ui.INK, "size": 12},
                    cliponaxis=False,
                    customdata=p[["aircraft", "persistent_pct", "opencontrails_scenes"]].to_numpy(),
                    hovertemplate="<b>%{y}</b><br>score %{x:.2f}<br>%{customdata[0]:,} aircraft"
                    "<br>%{customdata[1]:.1f}% contrail-prone cells"
                    "<br>%{customdata[2]} satellite scenes<extra></extra>",
                )
            )
            fig.update_xaxes(title="Score", range=[0, p.score.max() * 1.25])
            fig.update_yaxes(showline=False)
            ui.show(fig, 280)
            ui.data_table(
                p.sort_values("score", ascending=False).rename(
                    columns={
                        "region": "Region",
                        "aircraft": "Aircraft",
                        "positions": "Positions",
                        "density_per_1000_km2": "Positions per 1,000 km²",
                        "persistent_pct": "Contrail-prone cells (%)",
                        "opencontrails_scenes": "Satellite scenes",
                        "estimated_week_MiB": "Week of data (MiB)",
                        "score": "Score",
                    }
                ),
                column_config={
                    "Positions per 1,000 km²": st.column_config.NumberColumn(format="%.0f"),
                    "Contrail-prone cells (%)": st.column_config.NumberColumn(format="%.1f"),
                    "Week of data (MiB)": st.column_config.NumberColumn(format="%.0f"),
                    "Score": st.column_config.NumberColumn(format="%.2f"),
                },
            )
        else:
            ui.missing("region pilot", "python jobs/region_pilot.py")
