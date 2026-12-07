"""Atmospheric conditions: where, at which altitudes and hours, and why the air was
contrail-prone."""

import plotly.graph_objects as go
import streamlit as st
import ui

lead = ui.page_header("Atmospheric conditions")
day = ui.day_filter("conditions_day")

d = ui.on_day(ui.daily(), day)
c = ui.on_day(ui.conditions(), day)
c = c[c.valid > 0]

by_band = c.groupby("altitude_band_ft", as_index=False)[["favorable", "valid"]].sum()
by_band["pct"] = 100 * by_band.favorable / by_band.valid
by_band = by_band[by_band.valid >= 1000]
by_hour = c.groupby("hour_utc", as_index=False)[["favorable", "valid"]].sum()
by_hour["pct"] = 100 * by_hour.favorable / by_hour.valid

positions, valid, prone = d.positions.sum(), d.valid_waypoints.sum(), d.favorable_waypoints.sum()
top_band = by_band.loc[by_band.pct.idxmax()] if len(by_band) else None
top_hour = by_hour.loc[by_hour.pct.idxmax()] if len(by_hour) else None
share = 100 * prone / max(valid, 1)

text = f"<b>{share:.1f}%</b> of cruise positions were in contrail-prone air"
if top_band is not None and top_hour is not None:
    text += (
        f", most often at <b>{ui.band_label(top_band.altitude_band_ft)}</b> "
        f"and around <b>{int(top_hour.hour_utc):02d}:00 UTC</b>"
    )
text += ". Contrails persist only where the humidity over ice is above 100%."
ui.takeaway(lead, text)

ui.kpi_row(
    [
        {
            "label": "With weather",
            "value": f"{100 * valid / max(positions, 1):.1f}%",
            "sub": "of cruise positions",
            "help": "The rest fly above the top ERA5 level or after its last hour.",
        },
        {"label": "Contrail-prone", "value": f"{share:.1f}%", "sub": f"{prone:,} positions"},
        {
            "label": "Peak altitude",
            "value": ui.band_label(top_band.altitude_band_ft) if top_band is not None else "—",
            "sub": f"{top_band.pct:.1f}% contrail-prone" if top_band is not None else "",
        },
        {
            "label": "Peak hour",
            "value": f"{int(top_hour.hour_utc):02d}:00 UTC" if top_hour is not None else "—",
            "sub": f"{top_hour.pct:.1f}% contrail-prone" if top_hour is not None else "",
        },
    ]
)

pct_format = {"Contrail-prone (%)": st.column_config.NumberColumn(format="%.1f")}

# ------------------------------------------------------------------ where + which altitude
MAP_H = 440
left, right = st.columns([2, 1], gap="medium")
with left, ui.card("Where was the air contrail-prone?", "% of positions per 0.5° cell"):
    res = 0.5
    cells = ui.on_day(ui.condition_cells(res), day)
    cells = cells.groupby(["lat_c", "lon_c"], as_index=False)[["valid", "prone"]].sum()
    cells = cells[cells.valid >= 30]
    cells["pct"] = 100 * cells.prone / cells.valid
    cells["id"] = cells.lat_c.astype(str) + "_" + cells.lon_c.astype(str)
    square = [[0, 0], [res, 0], [res, res], [0, res], [0, 0]]
    geojson = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "id": i,
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[lo + dx, la + dy] for dx, dy in square]],
                },
            }
            for i, la, lo in zip(cells.id, cells.lat_c, cells.lon_c, strict=True)
        ],
    }
    fig = go.Figure(
        go.Choroplethmap(
            geojson=geojson,
            locations=cells.id,
            z=cells.pct,
            featureidkey="id",
            colorscale=ui.SEQUENTIAL,
            zmin=0,
            marker_opacity=0.85,
            marker_line_width=0,
            customdata=cells[["lat_c", "lon_c", "valid"]].to_numpy(),
            hovertemplate="%{customdata[0]:.1f}°N, %{customdata[1]:.1f}°<br>"
            "%{z:.1f}% contrail-prone<br>%{customdata[2]:,} positions<extra></extra>",
            colorbar={
                "ticksuffix": "%",
                "thickness": 10,
                "outlinewidth": 0,
                "tickfont": {"color": ui.INK2, "size": 11},
                "x": 1.0,
                "xanchor": "right",
                "len": 0.8,
                "bgcolor": "rgba(255,255,255,.85)",
            },
        )
    )
    fig.add_trace(ui.region_outline())
    ui.map_layout(fig, MAP_H)
    fig.update_layout(showlegend=False)
    ui.show(fig, MAP_H, is_map=True)
    ui.data_table(
        cells[["lat_c", "lon_c", "valid", "prone", "pct"]].rename(
            columns={
                "lat_c": "Cell south edge (°N)",
                "lon_c": "Cell west edge (°E)",
                "valid": "With weather",
                "prone": "Contrail-prone",
                "pct": "Contrail-prone (%)",
            }
        ),
        column_config=pct_format,
    )

with right, ui.card("At which altitudes?", "% contrail-prone per 2,000 ft band"):
    bands = by_band.sort_values("altitude_band_ft")
    labels = [ui.band_label(b) for b in bands.altitude_band_ft]
    fig = go.Figure(
        go.Scatter(
            x=bands.pct,
            y=labels,
            mode="lines+markers",
            line={"color": ui.BLUE, "width": 2},
            fill="tozerox",
            fillcolor="rgba(37,125,224,0.14)",
            customdata=bands.valid,
            hovertemplate="%{y}<br>%{x:.1f}% contrail-prone<br>%{customdata:,} positions"
            "<extra></extra>",
        )
    )
    if len(bands):
        p = bands.loc[bands.pct.idxmax()]
        fig.add_annotation(
            x=p.pct,
            y=ui.band_label(p.altitude_band_ft),
            text=f"<b>{p.pct:.1f}%</b>",
            showarrow=False,
            xanchor="left",
            xshift=10,
            font={"color": ui.INK, "size": 13},
        )
    fig.update_xaxes(ticksuffix="%", range=[0, (bands.pct.max() if len(bands) else 1) * 1.3])
    fig.update_yaxes(categoryorder="array", categoryarray=labels, showline=False)
    fig.update_layout(showlegend=False)
    ui.show(fig, MAP_H)
    ui.data_table(
        bands.assign(band=labels)[["band", "valid", "favorable", "pct"]].rename(
            columns={
                "band": "Altitude band",
                "valid": "With weather",
                "favorable": "Contrail-prone",
                "pct": "Contrail-prone (%)",
            }
        ),
        column_config=pct_format,
    )

# ------------------------------------------------------------------ when + why
c1, c2 = st.columns(2, gap="medium")
with c1, ui.card("At which hours and altitudes?", "% contrail-prone · local time is UTC−5"):
    g = c.groupby(["altitude_band_ft", "hour_utc"], as_index=False)[["favorable", "valid"]].sum()
    g["pct"] = 100 * g.favorable / g.valid
    z = g.pivot(index="altitude_band_ft", columns="hour_utc", values="pct").sort_index()
    n = g.pivot(index="altitude_band_ft", columns="hour_utc", values="valid").reindex_like(z)
    fig = go.Figure(
        go.Heatmap(
            z=z.to_numpy(),
            x=list(z.columns),
            y=[ui.band_label(b) for b in z.index],
            customdata=n.to_numpy(),
            colorscale=ui.SEQUENTIAL,
            zmin=0,
            colorbar={
                "thickness": 10,
                "outlinewidth": 0,
                "ticksuffix": "%",
                "tickfont": {"color": ui.INK2, "size": 11},
            },
            hovertemplate="%{y} · %{x}:00 UTC<br>%{z:.1f}% contrail-prone"
            "<br>%{customdata:,} positions<extra></extra>",
        )
    )
    fig.update_xaxes(title="Hour (UTC)", dtick=3, showline=False)
    fig.update_yaxes(showgrid=False)
    ui.show(fig, 360)
    ui.data_table(
        g.assign(band=g.altitude_band_ft.map(ui.band_label))[
            ["band", "hour_utc", "valid", "favorable", "pct"]
        ].rename(
            columns={
                "band": "Altitude band",
                "hour_utc": "Hour (UTC)",
                "valid": "With weather",
                "favorable": "Contrail-prone",
                "pct": "Contrail-prone (%)",
            }
        ),
        column_config=pct_format,
    )

with c2, ui.card("Why there? Ice-supersaturated air", "Positions by humidity over ice"):
    hh = ui.on_day(ui.humidity_hist(), day).groupby("bin", as_index=False)[["positions", "prone"]]
    hh = hh.sum().sort_values("bin")
    x = hh.bin + 2.5  # bin centres
    fig = go.Figure()
    fig.add_vrect(x0=100, x1=180, fillcolor="rgba(244,114,48,0.07)", line_width=0, layer="below")
    fig.add_vline(x=100, line={"color": ui.INK2, "width": 1, "dash": "dot"})
    fig.add_annotation(
        x=102,
        y=1,
        yref="paper",
        text="Above 100%: contrails can persist",
        showarrow=False,
        xanchor="left",
        yanchor="top",
        font={"color": ui.INK2, "size": 12},
    )
    fig.add_trace(
        go.Scatter(
            x=x,
            y=hh.positions,
            name="All positions",
            mode="lines",
            line={"color": ui.BLUE, "width": 2, "shape": "spline"},
            fill="tozeroy",
            fillcolor="rgba(37,125,224,0.12)",
            hovertemplate="%{x:.0f}% humidity over ice<br>%{y:,} positions<extra></extra>",
        )
    )
    fig.add_trace(
        go.Scatter(
            x=x,
            y=hh.prone,
            name="Contrail-prone",
            mode="lines",
            line={"color": ui.ORANGE, "width": 2, "shape": "spline"},
            fill="tozeroy",
            fillcolor="rgba(244,114,48,0.35)",
            hovertemplate="%{x:.0f}% humidity over ice<br>%{y:,} contrail-prone<extra></extra>",
        )
    )
    fig.update_xaxes(title="Humidity over ice", ticksuffix="%", range=[0, 180], dtick=20)
    fig.update_yaxes(title="Positions", tickformat="~s", rangemode="tozero")
    ui.show(fig, 360)
    ui.data_table(
        hh.rename(
            columns={
                "bin": "Humidity over ice from (%)",
                "positions": "With weather",
                "prone": "Contrail-prone",
            }
        )
    )
