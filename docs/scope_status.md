# SkyTrace: scope, status and the December 9 demo

*Written December 7, 2026, from the repo at `bf31488` plus the uncommitted dashboard rebuild. Numbers come from the December 6–7 run in `data/processed/`.*

This page compares the project scope in the [meeting minutes](SkyTrace_Meeting_Minutes_and_Project_Scope.pdf) with what the repo does today. It then lists what to show on Wednesday, December 9, and what to finish before then.

## 1. The scope in one paragraph

Build a scalable Apache Spark pipeline that answers three questions:
1. Which flights are likely to leave persistent contrails?
2. How much warming do those contrails cause?
3. Would flying higher or lower avoid that warming without burning too much extra fuel?

Historical flight and weather data are the test bed. The long-term use is climate-aware flight planning with forecast weather. The minutes proposed a US Midwest region, one year of weekly samples (for seasonal variation), OpenSky flights, ERA5 weather, and OpenContrails satellite data to check the predictions.

## 2. Scope against status

| Scope item | What we have | Status |
|---|---|---|
| **Region:** Midwest, compare a western and an eastern box | A one-day pilot (January 15, 2024) compared both boxes and ranked the eastern one first (36–46°N, 90–80°W) | Done, not yet signed off |
| **Period:** one year of weekly samples, to see seasonal variation | One week: January 15–21, 2024 | **Partial: biggest gap.** No season can be compared with another |
| **Flight data:** OpenSky weekly state vectors | ADSB.lol daily files instead, because OpenSky's public files were removed in November 2026. 4,217,730 cruise positions, 62,196 flight segments, 55% matched to an airline through BTS | Done, with a different source |
| **Weather data:** ERA5, hourly, 0.25° | ERA5 from Google's ARCO copy, with temperature and humidity every 6 hours and radiation hourly. No humidity correction yet | Done, with changes |
| **Match flights to weather** by time, place and altitude | Spark workers interpolate the weather to every position. 97.7% of positions get weather | Done |
| **Q1. Which flights form persistent contrails** | Schmidt–Appleman and ice-saturation tests at the flown altitude and at ±2,000 and ±4,000 ft. 5.0% of positions are in contrail-prone air; 9,729 flight segments spend at least a minute there | Done |
| **Q2. How much warming** | CoCiP (pycontrails) runs on Spark for every candidate. 1,130 flights modelled: net 1,264 TJ. **The top 10% of flights cause 79.5% of the warming** | Done, but for only **12% of candidates** (only steady cruise sections can be modelled) |
| **Q3. Altitude changes vs fuel** | The top 10% (113 flights) rerun at ±2,000 and ±4,000 ft with the Poll–Schumann fuel model. Example: +4,000 ft avoids 90% of their warming and saves 27 kg fuel per flight (median) | Done. Missing: one combined climate number (contrail warming vs extra CO₂) |
| **Check against observed contrails** (OpenContrails) | Not possible: its labels end April 2020; ADSB.lol starts February 2023. Nothing replaces it yet | **Not done** |
| **Scalable Spark pipeline** | Every heavy step is a Spark job. Benchmarks exist only for the screening step, on one laptop: 1 and 2 cores and a 2-executor local cluster, at 1, 3 and 7 days. 2 cores are 2.2× faster than 1. No cluster run | **Partial** |
| **Forecast-weather application** | The screening also runs as Spark Structured Streaming. Replaying the archived week works (7 micro-batches, restart test passed). A live mode (OpenSky API + NOAA GFS forecasts) is coded but needs an OpenSky API token | Prototype |
| **Dashboard** | 7 Streamlit pages (see section 3) | Done, uncommitted |
| **Shared decisions** (region, dates, data source, cleaning rules, climate metric) | Proposed in [decisions.md](decisions.md); not signed off. Climate metric (energy forcing per flight) not agreed | Open |

## 3. What to show on Wednesday

A suggested 10-minute walk through the dashboard (`streamlit run dashboard/app.py` from the repo root). Each step answers one scope question.

| # | Page | Scope question | Line to say |
|---|---|---|---|
| 1 | Overview | All three | "A few flights cause most of the warming: the top 10% cause 79.5% of it." |
| 2 | Atmospheric conditions | Q1 | "5% of cruise positions were in contrail-prone air, from 16.4% on January 18 to 0.1% on January 20." |
| 3 | Flight explorer, flight `a41131_1705624271` (Delta 1019) | Q2, Q3 | "343 TJ of warming. Flying 4,000 ft higher avoids all of it and burns about 80 kg less fuel." |
| 4 | Altitude scenarios | Q3 | "Climbing 4,000 ft avoids 90% of the top flights' warming and saves fuel. Descending 4,000 ft avoids 83% but costs about 100 kg extra per flight." |
| 5 | Routes and airlines | Q1, Q2 | Which airlines and routes spend the most time in contrail-prone air |
| 6 | Data pipeline | Data | From raw ADS-B positions to modelled flights; why the eastern box |
| 7 | Spark performance | Scalability | "CoCiP modelled 1,130 flights plus 113 reruns in under 2 minutes on one machine." Streaming micro-batches |

Say plainly, at the start or end:
- the figures are **model estimates**, not checked against observed contrails;
- they cover **one winter week** and **one region**;
- CoCiP ran on **1,130 of 9,729** candidate flights (steady cruise sections only).

## 4. To do before Wednesday

Rough effort in brackets.

**Must do: the demo depends on these**

| # | Task | Why |
|---|---|---|
| 1 | Commit and push the dashboard rebuild and the README (now uncommitted on one laptop) [15 min] | Everyone demos the same version |
| 2 | Rehearse on the demo laptop: open all 7 pages and check each loads. If it is a different laptop, copy `data/processed/` (with `cocip_flight.csv`, `cocip_waypoint/`, `cocip_run.json`) [1 h] | Pages fall back to the old 28-section sample when the CoCiP files are missing |
| 3 | Add the three caveats from section 3 to the Overview page [1 h] | The page states findings with no caveat today |
| 4 | If showing the streaming replay live: delete `data/interim/stream/replay/checkpoint/` and `matched/` first, and rehearse [30 min] | A second replay otherwise processes nothing |

**Should do: each strengthens a weak scope item**

| # | Task | Scope item |
|---|---|---|
| 5 | Rerun the screening benchmark with more cores: `python jobs/benchmark.py --masters "local[1]" "local[2]" "local[4]" "local[8]"` (about 15 min), and add `local[4]` and `local[8]` to `MASTERS` in [dashboard/views/performance.py](../dashboard/views/performance.py) [1 h] | Scalability: a 4-point scaling curve instead of 2 |
| 6 | Time `run_cocip.py` at `local[2]`, `local[4]` and `local[8]` [1 h] | Scalability for the slowest step |
| 7 | Sensitivity run: `run_cocip.py --met-buffer-deg 60` on a copy of `data/processed/` (it overwrites its outputs), and show the change in total warming (the commit measured +22%) [1 h] | Stands in for validation: shows how much one model setting moves the result |
| 8 | Add `run_cocip.py` to `run_pipeline.py` [30 min] | One command runs the whole study |

**Won't make it: present these as limitations and next steps**

| Item | Why not by Wednesday |
|---|---|
| More weeks, for seasons | Each week means about 2.8 GB of flight files, about 15 GB of ERA5 transfer and a full rerun |
| Cluster runs | No cluster available so far |
| Check against observed contrails | No satellite dataset overlaps our dates |
| ERA5 humidity correction | Changes every number; do it after the demo and rebaseline |
| Modelling climbs, descents and patchy flights | CoCiP needs steady cruise sections; widening this needs method work |
| One combined climate number for altitude changes | Needs an agreed conversion of CO₂ to the same units as contrail warming |
