# SkyTrace
**Large-Scale Contrail Detection and Climate Impact Analysis Using Apache Spark**

Amala Rashmi Kumar · Karine Chen · Siddhi Mhatre · Simranjeet Singh

> **In the team repo.** This folder holds the prototype's code, docs, report (`SkyTrace.html`) and small result tables. Two parts are not in git because of their size: the inputs in `data/` (270 MB) and the per-position table `results/waypoints/` (160 MB). Copy `data/` from the original `skytrace-codex` zip into this folder before running `python run.py`; copy `results/waypoints/` too if you want the dashboard's track view or the parity test without rerunning. Run everything from inside `prototype/`, in its own environment from `requirements.txt`. The team's code lives in `../src/skytrace/`; see the main README for which parts have been ported.

SkyTrace processes incoming aircraft observations with Spark Structured Streaming, matches each observed position to pressure-level weather in a Python worker on a Spark executor, and screens for persistent contrails. The reproducible study uses January 15–21, 2024 in the Eastern Midwest / Great Lakes (36–46°N, 90–80°W). The one-day pilot includes the western and combined boxes. Flight positions come from ADSB.lol, weather from ERA5, aircraft types and registrations from OpenSky, and reported domestic airport pairs from US DOT/BTS.

## Run on Python 3.11
Open a terminal in the extracted folder. The complete study was exercised with Python 3.11, OpenJDK 21 and Spark 4.0.2 on Linux. Use Java 17 or 21. Allow about 8 GB RAM and several GB of free disk for Spark and the Python environment.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
java -version
python run.py
streamlit run dashboard.py
```

The school-project run reads the included records without contacting flight or weather providers. It selects the region, prepares weather lookup files, processes streaming micro-batches, builds event-time flight segments, matches airport pairs, executes climate experiments, builds the offline HTML report and checks the outputs. Existing stream checkpoints resume committed work. To time a fresh replay, choose **new paired output and checkpoint directories** with the commands in STREAMING.md. The optional `python run.py --benchmark` repeats the scaling suite. The bundled benchmark results are available immediately. If your shell calls Python 3.11 `python3`, substitute that executable in the first line.

## What to open
| File or directory | Contents |
|---|---|
| SkyTrace.html / dashboard.py | Offline report / interactive Streamlit + Plotly application |
| results/pilot.csv, selection.json | Measured region comparison and decision |
| results/stream_progress.json | Spark's per-trigger input row counts, rates and durations for the archived replay |
| results/waypoints/ | Day-partitioned results of distributed interpolation and screening at recorded altitude and ±2,000/4,000 ft |
| results/daily.csv, conditions/ | Counts by date, and Spark SQL summaries by UTC hour, altitude band and atmospheric conditions |
| results/flight_screening/, flight_routes/ | Regional flight segments, exposure seconds and nullable airport-pair attribution |
| results/airport_pairs.csv, corridors/ | Exposure by matched airport pair, or by observed 1° entry/exit cell where airports are unknown |
| results/altitude_scenarios.csv, modeled_baseline_ranking.csv | CoCiP energy forcing and Poll–Schumann fuel/CO₂ comparisons on selected continuous cruise sections |
| results/spark_benchmarks.csv | Individual timed trials, throughput, configuration, days, weather strategy, shuffle partitions and counts |
| results/restart_test.json | Observed result of a two-delivery stream restart test |
| STREAMING.md, SCALING.md | Classroom demonstration, live-input contract, weather, cluster deployment, experiments and interpretation |
| SOURCES.md, results/input_manifest.csv | Source attribution, input file sizes and SHA-256 hashes |

## Physical and data methods
Real positions are sampled at most once per ICAO address per 30-second interval at barometric altitude ≥7,000 m. A larger bounding box is used for climate modeling so simulated contrails can drift outside the flight region. Regional archive matching uses 0.25° ERA5 on nine pressure levels from 150 to 450 hPa, sampled every six hours plus the final 23 UTC analysis. The radiation fields used in CoCiP are hourly. Each streaming worker interpolates temperature and specific humidity in latitude, longitude, pressure and time. The screening test requires both the Schmidt–Appleman criterion and ice-relative humidity ≥100%. Engine efficiency for screening is 0.35. Missing weather outside the slab's interpolation range yields a null flag and is reported separately. The final study hour after the last ERA5 snapshot has incomplete matching.

The pilot uses four analysis times and counts valid grid-point/level/time cells equally. Its weekly input estimate extrapolates clipped regional Parquet flight bytes and weather array bytes from one day. It excludes the regional weather halo, intermediate relations and result files. The region score averages relative traffic, density, atmospheric suitability and inverse storage cost. The published OpenContrails label dates exclude this week, giving all three regions zero satellite overlap.

To reconstruct regional flight segments, Spark sorts all received events by event time for each aircraft. It selects the earliest observation in a 30-second bin; for equal timestamps it uses stable positional tie-breakers. Gaps over 30 minutes or implausible jumps split a segment. Intervals longer than two minutes receive no exposure credit. A candidate accumulates at least one minute in favorable conditions. Delayed observations are included when the bounded flight summary is rebuilt. Streaming waypoint alerts and retrospective complete-flight summaries serve different purposes.

For route analysis, a January 2024 OpenSky registration joins an aircraft address to BTS records. Scheduled departure in the airport's local timezone plus the reported signed delay gives actual gate departure. Actual taxi-out, taxi-in and elapsed times yield an airborne time interval. A regional segment receives an airport pair only when a single operated, nondiverted BTS flight for that address contains its entire observed time interval. General aviation, international operations outside this BTS table, missing registrations and ambiguous matches remain unattributed. When rebuilding from official monthly references, the preparation code retains records overlapping the study week. `routes.py --bts-zip FILE --registry FILE --prepare-only` rebuilds the bundled lookup after flight segments exist.

Climate runs use actual recorded horizontal tracks. The default sample selects up to 28 high-exposure, steady continuous sections balanced across available UTC days. It ranks eligible sections within each day by exposure, then fills the sample across day ranks. Each baseline uses CoCiP plus Poll–Schumann; the three highest baseline EF sections receive feasible ±2,000/4,000 ft alternatives within FL280–410. All estimates refer to the observed cruise section. They exclude transition fuel, ATC restrictions and downstream changes. The sample ranking describes modeled sections; regional airport-pair exposure is a screening measure, not a region-wide energy-forcing ranking. `python model.py --limit 0 --alternatives 10` evaluates all eligible sections under the same continuity and weather-window filters.

## Main result
On the pilot day, east had 4,571 distinct aircraft, 598.0 positions per 1,000 km², 5.45% favorable atmospheric cells, zero overlapping labeled scenes and an estimated 98.0 MiB of clipped weekly inputs. Across seven days, 4,217,704 positions from 11,476 distinct aircraft were retained. ERA5 matched 4,120,739. Of these, 206,504 (5.01%) passed both tests. The favorable share peaked on January 18 at 16.43%. These are modeled atmospheric conditions and climate scenarios; satellite confirmation is unavailable for this week.

The executed run matched 34,444 of 62,196 regional segments to one of 1,827 directed BTS airport pairs. The climate tables contain 28 baselines and 11 physically in-band altitude variants. Twenty-two sampled baselines had a unique airport-pair match. Some simulated contrails drifted beyond the weather domain, so the estimated EF for affected cases can be truncated. Raw ERA5 humidity is used consistently and can bias persistence estimates. Live OpenSky collection requires an available provider endpoint and appropriate access; the restart demonstration used archived observations arriving while the stream was running.
