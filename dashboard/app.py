"""SkyTrace dashboard (Streamlit). Reads the pipeline outputs in <processed>.

    streamlit run dashboard/app.py
    SKYTRACE_CONFIG=configs/project.yaml streamlit run dashboard/app.py   # another config

Run it from the repository root so .streamlit/config.toml (the theme) is picked up.
Pages are in dashboard/views/; data loading, theme and shared components in dashboard/ui.py.

Every page opens with a one-sentence takeaway computed from the data.

Study results
  Overview                headline numbers, warming map, concentration, day vs night warming,
                          hourly exposure, before/after
  Atmospheric conditions  where, at which altitudes and hours, and why the air was contrail-prone
  Routes and airlines     airline share, exposure vs warming, corridor map, most exposed routes
  Flight explorer         one flight's track, the air it flew through, its contrail warming
  Altitude scenarios      contrail-prone air at every altitude for all flights, warming avoided
                          against fuel and CO₂, best change per flight
Pipeline and engineering
  Data pipeline           raw positions to modelled flights, cleaning funnel, route matching, region
  Spark performance       benchmark scaling, CoCiP run, streaming micro-batches
"""

from __future__ import annotations

import streamlit as st

st.set_page_config(page_title="SkyTrace", page_icon=":material/flight:", layout="wide")

import ui

ui.apply_theme()

if not ui.has_results():
    st.error(f"No results in {ui.R}. Run python jobs/run_pipeline.py first.")
    st.stop()

pages = {
    "Study results": [
        st.Page("views/overview.py", title="Overview", icon=":material/dashboard:", default=True),
        st.Page("views/conditions.py", title="Atmospheric conditions", icon=":material/cloud:"),
        st.Page(
            "views/routes.py", title="Routes and airlines", icon=":material/connecting_airports:"
        ),
        st.Page("views/flight.py", title="Flight explorer", icon=":material/travel_explore:"),
        st.Page("views/scenarios.py", title="Altitude scenarios", icon=":material/swap_vert:"),
    ],
    "Pipeline and engineering": [
        st.Page("views/data_quality.py", title="Data pipeline", icon=":material/filter_alt:"),
        st.Page("views/performance.py", title="Spark performance", icon=":material/speed:"),
    ],
}
st.navigation(pages).run()
