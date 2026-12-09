"""Overview: the week's headline numbers and main findings on one screen."""

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import ui

lead = ui.page_header("Overview")
day = ui.day_filter("overview_day")

fl = ui.flights()
daily = ui.daily()
f = ui.on_day(fl, day)
d = ui.on_day(daily, day)
model = ui.cocip()
if model:
    base_all, shifts_all, source = model
    base = ui.on_day(base_all, day)
    summary = ui.shift_summary(base, ui.on_day(shifts_all, day)).dropna(subset=["pct_avoided"])
has_warming = bool(model) and bool((base.ef_TJ > 0).any())
share = ui.top_share(base.ef_TJ) if has_warming else np.nan
best = summary.loc[summary.pct_avoided.idxmax()] if model and len(summary) else None

# ------------------------------------------------------------------ takeaway + numbers
pct = 100 * d.favorable_waypoints.sum() / max(d.valid_waypoints.sum(), 1)
if day is None:
    peak = daily.loc[daily.favorable_pct.idxmax()]
    text = (
        f"<b>{pct:.1f}%</b> of cruise positions were in contrail-prone air, "
        f"most on <b>{peak.label}</b> ({peak.favorable_pct:.0f}%)."
    )
else:
    text = (
        f"On <b>{ui.DAY_LABELS[day]}</b>, <b>{pct:.1f}%</b> of cruise positions were "
        "in contrail-prone air."
    )
if has_warming:
    text += f" The top 10% of modelled flights caused <b>{share:.0f}%</b> of the contrail warming"
    if best is not None:
        way = "higher" if best.shift_ft > 0 else "lower"
        text += (
            f"; flying them <b>{abs(best.shift_ft):,} ft {way}</b> would avoid "
            f"<b>{best.pct_avoided:.0f}%</b> of it."
        )
    else:
        text += "."
ui.takeaway(lead, text)

items = [
    {
        "label": "Flight segments",
        "value": f"{len(f):,}",
        "sub": f"{f.icao24.nunique():,} aircraft",
        "help": "Cruise segments at or above 7,000 m inside the study region.",
    },
    {
        "label": "Contrail-prone air",
        "value": f"{pct:.1f}%",
        "sub": "of cruise positions",
        "help": "Cold and humid enough for a contrail to form and persist "
        "(Schmidt–Appleman criterion and ice saturation).",
    },
]
if model and len(base):
    items += [
        {
            "label": "Modelled with CoCiP",
            "value": f"{len(base):,}",
            "sub": f"{(base.ef_TJ > 0).sum():,} warming · {(base.ef_TJ < 0).sum():,} cooling",
        },
        {
            "label": "Top 10% of flights",
            "value": f"{share:.0f}%" if has_warming else "—",
            "sub": "of contrail warming",
            "help": "Flights ranked by energy forcing, the extra energy their contrail traps.",
        },
    ]
    if best is not None:
        items.append(
            {
                "label": f"Flying {best.change} avoids",
                "value": f"{best.pct_avoided:.0f}%",
                "sub": f"of the warming · {ui.signed(best.median_extra_fuel_kg, 'kg')} fuel",
                "help": "Top 10% of flights by warming, rerun at the shifted altitude. "
                f"Per flight (median): {ui.signed(best.median_extra_fuel_kg, 'kg')} fuel, "
                f"{ui.signed(best.median_extra_co2_kg, 'kg')} CO₂ "
                f"({ui.KG_CO2_PER_KG_FUEL} kg of CO₂ per kg of fuel).",
            }
        )
ui.kpi_row(items)

if not model:
    ui.missing("contrail model results", "python jobs/run_cocip.py")

# ------------------------------------------------------------------ map + concentration
MAP_H = 460
left, right = st.columns([2, 1], gap="medium")
with left, ui.card("Where did contrails warm or cool?", "Red warms · blue cools · gray: none"):
    if model:
        w = ui.cocip_track()
        ui.show(ui.ef_map(w[w.flight_id.isin(base.flight_id)], MAP_H), MAP_H, is_map=True)
    else:
        st.caption("Run the contrail model to fill this map.")

with right, ui.card("Do a few flights cause most of it?", "Flights ranked by contrail warming"):
    if not has_warming:
        st.caption("No modelled contrail warming for this selection.")
    else:
        e = np.sort(base.ef_TJ.clip(lower=0).to_numpy())[::-1]
        x = np.r_[0, np.arange(1, len(e) + 1) / len(e) * 100]
        y = np.r_[0, np.cumsum(e) / e.sum() * 100]
        fig = go.Figure()
        fig.add_trace(
            go.Scatter(x=[0, 100], y=[0, 100], mode="lines", line={"color": ui.AXIS, "width": 1})
        )
        fig.add_trace(
            go.Scatter(
                x=x,
                y=y,
                mode="lines",
                line={"color": ui.BLUE, "width": 2.5},
                fill="tonexty",
                fillcolor="rgba(37,125,224,0.10)",
                hovertemplate="Top %{x:.0f}% of flights<br>cause %{y:.0f}% of the warming"
                "<extra></extra>",
            )
        )
        fig.add_trace(
            go.Scatter(x=[10], y=[share], mode="markers", marker={"size": 10, "color": ui.BLUE})
        )
        fig.add_annotation(
            x=10,
            y=share,
            text=f"<b>Top 10% → {share:.0f}%</b>",
            showarrow=True,
            arrowhead=0,
            ax=55,
            ay=30,
            font={"color": ui.INK, "size": 13},
            arrowcolor=ui.INK2,
        )
        fig.update_xaxes(title="Share of flights", ticksuffix="%", range=[0, 100])
        fig.update_yaxes(title="Share of warming", ticksuffix="%", range=[0, 104])
        fig.update_layout(showlegend=False)
        for t in fig.data[::2]:
            t.hoverinfo = "skip"
        ui.show(fig, MAP_H)

# ------------------------------------------------------------------ day vs night
sun = ui.contrail_sun() if model else None
if model and len(base):
    sun = sun[sun.flight_id.isin(base.flight_id)]
    sun = sun.assign(warm=sun.ef_TJ.clip(lower=0), cool=sun.ef_TJ.clip(upper=0))
if model and len(base) and (sun.ef_TJ != 0).any():
    by_hour = (
        sun.groupby("solar_hour")
        .agg(
            net=("ef_TJ", "sum"),
            warm=("warm", "sum"),
            cool=("cool", "sum"),
            minutes=("ef_TJ", lambda s: int((s != 0).sum())),
            daylight=("daylight", "mean"),
        )
        .reindex(range(24))
        .fillna({"net": 0.0, "warm": 0.0, "cool": 0.0, "minutes": 0})
        .astype({"minutes": int})
        .rename_axis("solar_hour")
        .reset_index()
    )
    by_hour["sun"] = np.select(
        [by_hour.daylight >= 0.5, by_hour.daylight < 0.5], ["Day", "Night"], default="—"
    )
    # Hours when the sun was down for most contrails, as runs of consecutive hours.
    night = by_hour.solar_hour[by_hour.sun == "Night"].tolist()
    runs = []
    for h in night:
        if runs and h == runs[-1][1] + 1:
            runs[-1][1] = h
        else:
            runs.append([h, h])

    c1, c2 = st.columns([2, 1], gap="medium")
    with (
        c1,
        ui.card(
            "When do contrails warm, and when do they cool?",
            "Net contrail warming by local solar time when the contrail formed · shaded: night",
        ),
    ):
        fig = go.Figure()
        for a, b in runs:
            fig.add_vrect(
                x0=a - 0.5, x1=b + 0.5, fillcolor="rgba(25,25,25,0.05)", line_width=0, layer="below"
            )
            fig.add_annotation(
                x=(a + b) / 2,
                y=1,
                yref="paper",
                text="Night",
                showarrow=False,
                yanchor="top",
                font={"color": ui.INK2, "size": 12},
            )
        fig.add_hline(y=0, line={"color": ui.AXIS, "width": 1})
        fig.add_trace(
            go.Bar(
                x=by_hour.solar_hour,
                y=by_hour.net,
                marker={"color": np.where(by_hour.net >= 0, ui.WARM, ui.COOL)},
                customdata=np.column_stack([by_hour.warm, by_hour.cool, by_hour.minutes]),
                hovertemplate="%{x:02d}:00–%{x:02d}:59 solar time<br><b>%{y:+,.0f} TJ</b> net"
                "<br>%{customdata[0]:,.0f} TJ warming · %{customdata[1]:,.0f} TJ cooling"
                "<br>%{customdata[2]:,} min of flight leaving a persistent contrail"
                "<extra></extra>",
            )
        )
        fig.update_xaxes(
            title="Local solar time when the contrail formed",
            tickvals=list(range(0, 24, 3)),
            ticktext=[f"{h:02d}:00" for h in range(0, 24, 3)],
            range=[-0.6, 23.6],
        )
        fig.update_yaxes(title="Net warming (TJ)", tickformat=",")
        fig.update_layout(showlegend=False)
        ui.show(fig, 320)
        ui.data_table(
            by_hour[["solar_hour", "sun", "minutes", "warm", "cool", "net"]].rename(
                columns={
                    "solar_hour": "Solar hour",
                    "sun": "Sun",
                    "minutes": "Minutes with a contrail",
                    "warm": "Warming (TJ)",
                    "cool": "Cooling (TJ)",
                    "net": "Net (TJ)",
                }
            ),
            column_config={
                c: st.column_config.NumberColumn(format="%.0f")
                for c in ["Warming (TJ)", "Cooling (TJ)", "Net (TJ)"]
            },
        )

    with (
        c2,
        ui.card(
            "Do daytime contrails offset night ones?",
            "Split by whether the sun was up when the contrail formed",
        ),
    ):
        split = (
            sun.assign(sun=np.where(sun.daylight, "Formed in daylight", "Formed at night"))
            .groupby("sun")
            .agg(warm=("warm", "sum"), cool=("cool", "sum"), net=("ef_TJ", "sum"))
            .reindex(["Formed at night", "Formed in daylight"])  # bottom -> top
            .fillna(0.0)
        )
        fig = go.Figure()
        for col, name, color in (("warm", "Warming", ui.WARM), ("cool", "Cooling", ui.COOL)):
            fig.add_trace(
                go.Bar(
                    y=split.index,
                    x=split[col],
                    orientation="h",
                    name=name,
                    marker={"color": color},
                    hovertemplate=f"%{{y}}<br>{name}: %{{x:,.0f}} TJ<extra></extra>",
                )
            )
        reach = max(float(split.warm.max()), 1.0)
        for label, r in split.iterrows():
            fig.add_annotation(
                x=reach,
                y=label,
                text=f"<b>net {ui.signed(r.net, 'TJ')}</b>",
                showarrow=False,
                xanchor="left",
                xshift=8,
                font={"color": ui.INK, "size": 13},
            )
        lo = float(split.cool.min())
        fig.add_vline(x=0, line={"color": ui.AXIS, "width": 1})
        fig.update_layout(barmode="relative")
        fig.update_xaxes(
            title="Contrail warming (TJ)", tickformat=",", range=[lo * 1.08, reach * 2.0]
        )
        fig.update_yaxes(showline=False)
        ui.show(fig, 320)
        st.caption(
            f"Overall net: **{ui.signed(split.net.sum(), 'TJ')}**, the difference between "
            f"{split.warm.sum():,.0f} TJ of warming and {-split.cool.sum():,.0f} TJ of cooling. "
            "By day, contrails also reflect sunlight; at night they only trap heat."
        )

# ------------------------------------------------------------------ when + what if
c1, c2 = st.columns([2, 1], gap="medium")
with c1, ui.card("When was the air contrail-prone?", "% of cruise positions, per UTC hour"):
    c = ui.on_day(ui.conditions(), day)
    h = c.groupby(["day", "hour_utc"], as_index=False)[["favorable", "valid"]].sum()
    h["time"] = pd.to_datetime(h.day) + pd.to_timedelta(h.hour_utc, unit="h")
    # Hours with few positions (overnight) give noisy shares; leave them out.
    h["pct"] = np.where(h.valid >= 200, 100 * h.favorable / h.valid.clip(lower=1), np.nan)
    h = h.sort_values("time")
    fig = go.Figure(
        go.Scatter(
            x=h.time,
            y=h.pct,
            mode="lines",
            line={"color": ui.BLUE, "width": 2},
            fill="tozeroy",
            fillcolor="rgba(37,125,224,0.14)",
            customdata=h.valid,
            hovertemplate="%{x|%a %d, %H:00} UTC<br>%{y:.1f}% contrail-prone"
            "<br>%{customdata:,} positions<extra></extra>",
        )
    )
    ymax = 10.0
    if h.pct.notna().any():
        p = h.loc[h.pct.idxmax()]
        ymax = float(p.pct)
        fig.add_trace(
            go.Scatter(
                x=[p.time],
                y=[p.pct],
                mode="markers",
                marker={"color": ui.BLUE, "size": 9},
                hoverinfo="skip",
            )
        )
        fig.add_annotation(
            x=p.time,
            y=p.pct,
            text=f"<b>{p.pct:.0f}%</b> · {p.time:%a %H:00}",
            showarrow=False,
            yshift=14,
            font={"color": ui.INK, "size": 12},
        )
    if day is None:
        fig.update_xaxes(dtick=86400000, tickformat="%a %d", ticklabelmode="period")
    else:
        fig.update_xaxes(dtick=3 * 3600000, tickformat="%H:%M")
    fig.update_yaxes(ticksuffix="%", range=[0, ymax * 1.2])
    fig.update_layout(showlegend=False)
    ui.show(fig, 300)
    ui.data_table(
        h[["day", "hour_utc", "valid", "favorable", "pct"]].rename(
            columns={
                "day": "Day",
                "hour_utc": "Hour (UTC)",
                "valid": "With weather",
                "favorable": "Contrail-prone",
                "pct": "Contrail-prone (%)",
            }
        ),
        column_config={"Contrail-prone (%)": st.column_config.NumberColumn(format="%.1f")},
    )

with c2, ui.card("Would flying higher or lower help?", "Warming of the top 10% of flights"):
    if model and len(summary):
        ui.show(ui.shift_dumbbell(summary), 300)
        ui.data_table(
            summary[
                ["change", "flights", "baseline_TJ", "avoided_TJ", "pct_avoided"]
                + ["median_extra_fuel_kg", "median_extra_co2_kg"]
            ].rename(
                columns={
                    "change": "Altitude change",
                    "flights": "Flights",
                    "baseline_TJ": "Warming at recorded altitude (TJ)",
                    "avoided_TJ": "Warming avoided (TJ)",
                    "pct_avoided": "Avoided (%)",
                    "median_extra_fuel_kg": "Fuel change per flight (kg, median)",
                    "median_extra_co2_kg": "CO₂ change per flight (kg, median)",
                }
            ),
            column_config={
                c: st.column_config.NumberColumn(format="%.0f")
                for c in [
                    "Warming at recorded altitude (TJ)",
                    "Warming avoided (TJ)",
                    "Avoided (%)",
                    "Fuel change per flight (kg, median)",
                    "CO₂ change per flight (kg, median)",
                ]
            },
        )
    else:
        st.caption("No altitude scenarios for this selection.")

# ------------------------------------------------------------------ top flights
if model and len(base):
    with ui.card("Which flights warmed the most?"):
        top = base.sort_values("ef_TJ", ascending=False).head(15)
        top = top.merge(
            ui.best_shift(shifts_all), on="flight_id", how="left", suffixes=("", "_best")
        )
        view = pd.DataFrame(
            {
                "Flight": top.flight_label.fillna(top.flight_id),
                "Route": top.route.fillna("—"),
                "Aircraft": top.aircraft,
                "Warming (TJ)": top.ef_TJ,
                "Best altitude change": top.best_change.fillna("—"),
                "Warming avoided (%)": 100 * top.avoided_TJ_best / top.ef_TJ,
                "Extra fuel (kg)": top.extra_fuel_kg_best,
                "Extra CO₂ (kg)": top.extra_co2_kg_best,
            }
        )
        st.dataframe(
            view,
            hide_index=True,
            column_config={
                "Aircraft": st.column_config.TextColumn(help="* type imputed from a similar one"),
                "Warming (TJ)": st.column_config.ProgressColumn(
                    format="%.0f", min_value=0, max_value=float(view["Warming (TJ)"].max())
                ),
                "Warming avoided (%)": st.column_config.NumberColumn(format="%.0f"),
                "Extra fuel (kg)": st.column_config.NumberColumn(format="%+.0f"),
                "Extra CO₂ (kg)": st.column_config.NumberColumn(format="%+.0f"),
            },
        )
        if source == "run_models":
            st.caption("From the 28-section jobs/run_models.py sample.")
