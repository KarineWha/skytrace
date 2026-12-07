"""Spark performance: run times, scaling with cores and data, CoCiP time, streaming batches."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import ui

lead = ui.page_header("Spark performance")

MASTERS = {
    "local[1]": "1 core",
    "local[2]": "2 cores",
    "local-cluster[2,1,768]": "2 executors × 1 core",
}

bench = ui.benchmarks()
run = ui.cocip_run()
replay = ui.stream_progress()

kpis, text = [], ""
if bench is not None:
    main = bench[(bench.partitions == 4) & bench.weather_reuse & (bench.layout == "round_robin")]
    med = main.groupby(["master", "days"], as_index=False).agg(
        seconds=("seconds", "median"), positions=("positions", "first")
    )
    week = med[med.days == med.days.max()].set_index("master").seconds
    if {"local[1]", "local[2]"} <= set(week.index):
        speedup = week["local[1]"] / week["local[2]"]
        text = (
            f"Screening the whole week takes <b>{week['local[2]']:.0f} s</b> on 2 cores, "
            f"<b>{speedup:.1f}×</b> faster than on 1 core"
        )
        kpis += [
            {
                "label": f"Screening {med.days.max()} days",
                "value": f"{week['local[2]']:.0f} s",
                "sub": f"2 cores · {med.positions.max() / 1e6:.1f} M positions",
            },
            {
                "label": "Speed-up, 1 → 2 cores",
                "value": f"{speedup:.1f}×",
                "sub": f"{week['local[1]']:.0f} s on 1 core",
            },
        ]
if run:
    text += (
        f"{'; ' if text else ''}CoCiP models all <b>{run['modelled']:,}</b> flights "
        f"in <b>{run['total_wall_s']:.0f} s</b>"
    )
    kpis.append(
        {
            "label": "CoCiP run",
            "value": f"{run['total_wall_s']:.0f} s",
            "sub": f"{run['modelled']:,} flights + {run['scenario_flights']} reruns",
        }
    )
if replay:
    kpis.append(
        {
            "label": "Streaming replay",
            "value": f"{len(replay)} batches",
            "sub": f"{sum(b['numInputRows'] for b in replay) / 1e6:.1f} M rows, one day each",
        }
    )
ui.takeaway(lead, text + "." if text else "")
if kpis:
    ui.kpi_row(kpis)

# ------------------------------------------------------------------ scaling
c1, c2 = st.columns(2, gap="medium")
with c1, ui.card("How does run time grow with data?", "Median of 2 runs · 1, 3 and 7 days"):
    if bench is None:
        ui.missing("benchmark", "python jobs/benchmark.py")
    else:
        fig = go.Figure()
        ends = []
        for i, (master, label) in enumerate(MASTERS.items()):
            m = med[med.master == master].sort_values("positions")
            if m.empty:
                continue
            fig.add_trace(
                go.Scatter(
                    x=m.positions,
                    y=m.seconds,
                    mode="lines+markers",
                    name=label,
                    line={"color": ui.CATEGORICAL[i]},
                    marker={"color": ui.CATEGORICAL[i]},
                    customdata=m.days,
                    hovertemplate=f"<b>{label}</b><br>%{{customdata}} days · "
                    "%{x:,} positions<br>%{y:.1f} s<extra></extra>",
                )
            )
            ends.append((float(m.seconds.iloc[-1]), float(m.positions.iloc[-1]), label))
        # Direct labels at the line ends, pushed apart when two ends nearly coincide.
        ends.sort()
        gap = 0.07 * max(e[0] for e in ends) if ends else 0
        for j, (y, x, label) in enumerate(ends):
            close_below = j > 0 and y - ends[j - 1][0] < gap
            close_above = j < len(ends) - 1 and ends[j + 1][0] - y < gap
            fig.add_annotation(
                x=x,
                y=y,
                text=label,
                showarrow=False,
                xanchor="left",
                xshift=8,
                yshift=9 if close_below else -9 if close_above else 0,
                font={"color": ui.INK2, "size": 12},
            )
        fig.update_xaxes(
            title="Positions screened", tickformat="~s", range=[0, med.positions.max() * 1.45]
        )
        fig.update_yaxes(title="Seconds", rangemode="tozero")
        ui.show(fig, 340)

with c2, ui.card("How fast is each setup?", "Positions per second, whole week"):
    if bench is not None:
        w = med[med.days == med.days.max()].copy()
        w["label"] = w.master.map(MASTERS).fillna(w.master)
        w["rate"] = w.positions / w.seconds
        w = w.sort_values("rate")
        fig = go.Figure(
            go.Bar(
                y=w.label,
                x=w.rate,
                orientation="h",
                marker_color=ui.BLUE,
                text=[f"{r / 1e3:,.0f}k/s" for r in w.rate],
                textposition="outside",
                cliponaxis=False,
                hovertemplate="%{y}<br>%{x:,.0f} positions per second<extra></extra>",
            )
        )
        fig.update_xaxes(range=[0, w.rate.max() * 1.25], tickformat="~s")
        fig.update_yaxes(showline=False)
        ui.show(fig, 340)

if bench is not None:
    with st.expander("All benchmark runs, including layout and weather-reuse variants"):
        view = bench.assign(setup=bench.master.map(MASTERS).fillna(bench.master)).rename(
            columns={
                "setup": "Setup",
                "days": "Days",
                "partitions": "Partitions",
                "layout": "Layout",
                "weather_reuse": "Weather reused",
                "positions": "Positions",
                "favorable": "Contrail-prone",
                "seconds": "Seconds",
                "positions_per_second": "Positions per second",
                "repeat": "Repeat",
            }
        )
        st.dataframe(
            view[
                [
                    "Setup",
                    "Days",
                    "Partitions",
                    "Layout",
                    "Weather reused",
                    "Positions",
                    "Contrail-prone",
                    "Seconds",
                    "Positions per second",
                    "Repeat",
                ]
            ],
            hide_index=True,
            column_config={
                "Seconds": st.column_config.NumberColumn(format="%.2f"),
                "Positions": st.column_config.NumberColumn(format="localized"),
                "Contrail-prone": st.column_config.NumberColumn(format="localized"),
                "Positions per second": st.column_config.NumberColumn(format="%,.0f"),
            },
        )

# ------------------------------------------------------------------ streaming + CoCiP
c3, c4 = st.columns(2, gap="medium")
with c3, ui.card("What did each streaming micro-batch do?", "Rows per micro-batch"):
    source = st.radio(
        "Stream",
        ["Historical replay", "Live watch"],
        horizontal=True,
        key="stream_source",
        label_visibility="collapsed",
    )
    batches = ui.stream_progress(live=source == "Live watch")
    if batches:
        b = pd.DataFrame(
            [
                {
                    "batch": x["batchId"],
                    "rows": x["numInputRows"],
                    "seconds": (x["durationMs"].get("triggerExecution") or 0) / 1000,
                    "timestamp": x["timestamp"],
                }
                for x in batches
            ]
        )
        fig = go.Figure(
            go.Bar(
                x=b.batch,
                y=b.rows,
                marker_color=ui.BLUE,
                customdata=b.seconds,
                hovertemplate="Batch %{x}<br>%{y:,} rows<br>%{customdata:.1f} s<extra></extra>",
            )
        )
        fig.update_xaxes(title="Micro-batch", dtick=1)
        fig.update_yaxes(title="Rows", tickformat="~s")
        ui.show(fig, 280)
        ui.data_table(
            b.rename(
                columns={
                    "batch": "Batch",
                    "rows": "Rows",
                    "seconds": "Seconds",
                    "timestamp": "Started (UTC)",
                }
            )
        )
    else:
        st.caption("No batches yet. Run python jobs/stream_match.py replay.")

with c4, ui.card("Where did the CoCiP run's time go?", "Wall-clock seconds"):
    if run:
        other = max(run["total_wall_s"] - run["baseline_wall_s"] - run["scenario_wall_s"], 0)
        parts = pd.DataFrame(
            {
                "Part": [
                    f"Baseline, {run['modelled']:,} flights",
                    f"Altitude reruns, {run['scenario_flights']} flights",
                    "Reading, counting, writing",
                ],
                "Seconds": [run["baseline_wall_s"], run["scenario_wall_s"], other],
            }
        )
        fig = go.Figure(
            go.Pie(
                labels=parts.Part,
                values=parts.Seconds,
                hole=0.62,
                sort=False,
                direction="clockwise",
                marker={
                    "colors": [ui.BLUE, ui.AQUA, ui.MUTED],
                    "line": {"color": "#ffffff", "width": 2},
                },
                texttemplate="<b>%{label}</b><br>%{value:.0f} s",
                textposition="outside",
                textfont={"color": ui.INK, "size": 12},
                hovertemplate="%{label}: %{value:.1f} s (%{percent})<extra></extra>",
            )
        )
        fig.add_annotation(
            text=f"<b>{run['total_wall_s']:.0f} s</b><br>total",
            showarrow=False,
            font={"color": ui.INK, "size": 18},
        )
        fig.update_layout(showlegend=False, margin={"l": 30, "r": 30, "t": 30, "b": 30})
        ui.show(fig, 280)
        ui.chips(
            [
                f"Spark {run['master']}",
                f"{run['default_parallelism']} parallel tasks",
                f"{run['buckets']} groups per day",
                f"{run['batch_size'] or 'grouped'} flight per CoCiP call"
                if run["batch_size"] == 1
                else f"{run['batch_size'] or 'grouped'} flights per CoCiP call",
                f"{run['errors']} model errors",
            ]
        )
    else:
        ui.missing("CoCiP run summary", "python jobs/run_cocip.py")
