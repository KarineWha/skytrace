"""Altitude scenarios: would flying higher or lower avoid the contrail warming, and at what
fuel cost?"""

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
import ui

lead = ui.page_header("Altitude scenarios")

model = ui.cocip()
if not model:
    ui.missing("contrail model results", "python jobs/run_cocip.py")
    st.stop()
base, shifts, source = model
if shifts.empty:
    ui.missing("altitude scenarios", "python jobs/run_cocip.py")
    st.stop()

summary = ui.shift_summary(base, shifts)
n_flights = shifts.flight_id.nunique()
ranked = summary.dropna(subset=["pct_avoided"])
if len(ranked):
    best = ranked.loc[ranked.pct_avoided.idxmax()]
    fuel = best.median_extra_fuel_kg
    cost = (
        f"saves <b>{-fuel:,.0f} kg</b> of fuel"
        if fuel < 0
        else f"costs <b>{fuel:,.0f} kg</b> of extra fuel"
    )
    ui.takeaway(
        lead,
        f"Flying <b>{abs(best.shift_ft):,} ft {'higher' if best.shift_ft > 0 else 'lower'}</b> "
        f"avoids <b>{best.pct_avoided:.0f}%</b> of the contrail warming of the {n_flights} "
        f"highest-warming flights, and {cost} per flight (median).",
    )

ui.kpi_row(
    [
        {
            "label": f"Flying {r.change}",
            "value": f"{r.pct_avoided:.0f}% avoided",
            "sub": f"{ui.signed(r.median_extra_fuel_kg, 'kg')} fuel · {r.flights} flights",
            "help": "Share of these flights' contrail warming avoided; fuel change is the "
            "median per flight over the modelled section.",
        }
        for r in summary.itertuples()
    ]
)

# ------------------------------------------------------------------ trade-off + best change
H = 360
c1, c2 = st.columns(2, gap="medium")
with c1, ui.card("Which change gives the most for the least fuel?", "Top-left is best"):
    x, y = summary.median_extra_fuel_kg, summary.pct_avoided
    pad = 0.4 * max(float(x.abs().max()), 1)
    lo, hi = min(float(x.min()), 0) - pad, max(float(x.max()), 0) + pad
    fig = go.Figure()
    fig.add_vrect(x0=lo, x1=0, fillcolor="rgba(0,184,148,0.07)", line_width=0, layer="below")
    fig.add_vline(x=0, line={"color": ui.AXIS, "width": 1})
    for label, xpos, anchor in (("Saves fuel", lo, "left"), ("Costs fuel", hi, "right")):
        fig.add_annotation(
            x=xpos,
            y=1,
            yref="paper",
            text=label,
            showarrow=False,
            xanchor=anchor,
            yanchor="top",
            font={"color": ui.INK2, "size": 12},
        )
    fig.add_trace(
        go.Scatter(
            x=x,
            y=y,
            mode="markers+text",
            text=[f"<b>{c}</b>" for c in summary.change],
            textposition="bottom center",
            textfont={"color": ui.INK, "size": 13},
            marker={
                "size": 20,
                "color": [ui.SHIFT_COLORS.get(c, ui.MUTED) for c in summary.change],
            },
            customdata=np.column_stack([summary.change, summary.flights]),
            hovertemplate="<b>%{customdata[0]}</b><br>%{y:.0f}% of the warming avoided"
            "<br>%{x:+.0f} kg fuel per flight (median)<br>%{customdata[1]} flights"
            "<extra></extra>",
        )
    )
    fig.update_xaxes(title="Fuel change per flight (kg, median)", range=[lo, hi])
    fig.update_yaxes(
        title="Warming avoided", ticksuffix="%", range=[min(0, float(y.min()) - 10), 108]
    )
    fig.update_layout(showlegend=False)
    ui.show(fig, H)
    ui.data_table(
        summary[["change", "flights", "pct_avoided", "median_extra_fuel_kg"]].rename(
            columns={
                "change": "Altitude change",
                "flights": "Flights",
                "pct_avoided": "Warming avoided (%)",
                "median_extra_fuel_kg": "Fuel change per flight (kg, median)",
            }
        ),
        column_config={
            c: st.column_config.NumberColumn(format="%.0f")
            for c in ["Warming avoided (%)", "Fuel change per flight (kg, median)"]
        },
    )

with c2, ui.card("Which change is best for each flight?", "Share of the rerun flights"):
    best_per_flight = ui.best_shift(shifts)
    counts = best_per_flight.best_change.value_counts().reindex(list(summary.change)).dropna()
    fig = go.Figure(
        go.Pie(
            labels=counts.index,
            values=counts.to_numpy(),
            hole=0.62,
            sort=False,
            direction="clockwise",
            marker={
                "colors": [ui.SHIFT_COLORS.get(c, ui.MUTED) for c in counts.index],
                "line": {"color": "#ffffff", "width": 2},
            },
            textinfo="label+percent",
            textposition="outside",
            textfont={"color": ui.INK, "size": 13},
            hovertemplate="<b>%{label}</b> is best for %{value} flights (%{percent})"
            "<extra></extra>",
        )
    )
    fig.add_annotation(
        text=f"<b>{len(best_per_flight)}</b><br>flights",
        showarrow=False,
        font={"color": ui.INK, "size": 18},
    )
    fig.update_layout(showlegend=False, margin={"l": 20, "r": 20, "t": 30, "b": 30})
    ui.show(fig, H)
    ui.data_table(
        counts.rename_axis("Best change").reset_index(name="Flights"),
    )

# ------------------------------------------------------------------ per flight
with ui.card("Flight by flight: warming avoided against extra fuel", "Top-left is best"):
    s = shifts.copy()
    s["Flight"] = s.flight_label.fillna(s.flight_id)
    s["Route"] = s.route.fillna("route unknown")
    fig = px.scatter(
        s,
        x="extra_fuel_kg",
        y="avoided_TJ",
        facet_col="shift_label",
        color="shift_label",
        color_discrete_map=ui.SHIFT_COLORS,
        category_orders={"shift_label": list(summary.change)},
        hover_data={
            "Flight": True,
            "Route": True,
            "aircraft": True,
            "extra_fuel_kg": ":+.0f",
            "avoided_TJ": ":+.1f",
            "shift_label": False,
        },
        labels={
            "extra_fuel_kg": "Extra fuel (kg)",
            "avoided_TJ": "Warming avoided (TJ)",
            "aircraft": "Aircraft",
        },
    )
    fig.for_each_annotation(
        lambda a: a.update(text=a.text.split("=")[-1], font={"color": ui.INK, "size": 13})
    )
    fig.add_hline(y=0, line_color=ui.AXIS, line_width=1)
    fig.add_vline(x=0, line_color=ui.AXIS, line_width=1)
    fig.update_xaxes(showline=False)
    fig.update_layout(margin={"t": 34}, showlegend=False)
    ui.show(fig, 360)

with ui.card("Which altitude change suits each flight?", "— not run · * imputed aircraft type"):
    pct = shifts.assign(
        pct=100 * shifts.avoided_TJ / shifts.flight_id.map(base.set_index("flight_id").ef_TJ)
    )
    wide = pct.pivot_table(index="flight_id", columns="shift_ft", values="pct")
    wide = wide[sorted(wide.columns, reverse=True)]
    wide.columns = [ui.fmt_shift(c) for c in wide.columns]
    wide = wide.apply(lambda col: col.map(lambda v: "—" if pd.isna(v) else f"{v:.0f}%"))
    best = ui.best_shift(shifts).set_index("flight_id")
    meta = base.set_index("flight_id").loc[wide.index]
    view = (
        pd.DataFrame(
            {
                "Flight": meta.flight_label.fillna(pd.Series(meta.index, index=meta.index)),
                "Route": meta.route.fillna("—"),
                "Aircraft": meta.aircraft,
                "Warming (TJ)": meta.ef_TJ,
            }
        )
        .join(
            best[["best_change", "extra_fuel_kg"]].rename(
                columns={"best_change": "Best change", "extra_fuel_kg": "Extra fuel (kg)"}
            )
        )
        .join(wide)
    )
    view = view.sort_values("Warming (TJ)", ascending=False)
    st.dataframe(
        view,
        hide_index=True,
        height=420,
        column_config={
            "Warming (TJ)": st.column_config.ProgressColumn(
                format="%.0f", min_value=0, max_value=float(np.nanmax(view["Warming (TJ)"]))
            ),
            "Extra fuel (kg)": st.column_config.NumberColumn(format="%+.0f"),
        },
    )
