# Work plan

Task lists per workstream, roughly in order. Tick items off in the commit that does them.
Each list names the files in [prototype/](../prototype/) that already do that work
(see "The prototype" in the README): port them into this repo's structure and
contracts rather than starting from scratch.

## Person 1: Flight data (Siddhi Mhatre)

Goal: clean, reconstructed flight trajectories as Parquet, keyed for the weather join.

Prototype: `tracks.py`, the segmentation part of `finalize_stream.py`, `metadata.py`,
`routes.py`. In this repo: `src/skytrace/flights/`, `jobs/build_flights.py`, `jobs/build_routes.py`.

- [x] Inspect the source; document columns, units, coverage and access in `docs/data_dictionary.md`
- [x] List which days exist, for the date decision (ADSB.lol: 2023-02-16 to 2026-08-29, six days missing)
- [x] Count aircraft and positions per candidate subregion (west, east, combined), for the region decision
- [x] Filter to the bounding box and cruise altitudes
- [x] Clean: drop invalid addresses, null positions and altitudes, on-ground points and rows outside the file's day
- [x] Thin to one position per aircraft per 30 s
- [x] Reconstruct trajectories: split each aircraft's points into segments on gaps and implausible jumps; assign `flight_id`
- [x] Add pressure, pressure level and `grid_key` with Spark expressions that match `skytrace.common.grid`
- [x] Write the `flights` table, partitioned by date, with row counts after every step
- [x] Aircraft type lookup (`aircraft_types`) from the OpenSky aircraft database
- [x] Check against the prototype: identical pilot counts, daily counts and all 62,196 flight IDs (`tests/test_prototype_parity.py`)
- [ ] Download one raw day; measure the real sampling interval and confirm the 30 s choice
- [ ] Run end to end from raw ADSB.lol files (so far checked on the prototype's reduced files)
- [x] Airline, flight number and airports from BTS on-time data (`routes.py`, `jobs/build_routes.py`); same 34,444 matched segments as the prototype
- [ ] Get sign-off on decisions 1, 2, 10, 11, 12 and the `flights` and `flight_routes` schemas

**Deliverables:** `flights` Parquet (two hours, one day, seven days); Spark job; data
dictionary section; row counts after each cleaning step.

## Person 2: Weather data (owner to be named)

Goal: ERA5 fields as Parquet with ice-relative humidity, keyed identically to the flight table.

Prototype: `weather.py` downloads ERA5 from Google's ARCO-ERA5 copy (no account needed):
nine levels 150–450 hPa every six hours, hourly top-of-atmosphere radiation for CoCiP,
over a padded box 28–56°N, 115–70°W so simulated contrails can drift. `stream.py prepare`
cuts it into daily arrays for interpolation.

- [ ] Choose ERA5 access: ARCO-ERA5 on Google Cloud (prototype) or the Copernicus Climate Data Store (account; API key in `~/.cdsapirc`); document it in `docs/data_dictionary.md`
- [ ] Download a sample (study box, cruise pressure levels, one day); document variables, units, grid and file sizes
- [ ] Confirm ERA5 availability for the study dates (proposed: January 15–21, 2024)
- [ ] Reproduce the share of contrail-favorable cells per candidate subregion (prototype, January 15: east 5.45%, west 4.58%, combined 5.02%)
- [ ] Convert to Parquet, one row per grid cell, level and hour
- [ ] Compute ice-relative humidity; document the formula
- [ ] Add `grid_key` with `skytrace.common.grid` (ERA5 files use 0–360° longitudes; the function accepts both)
- [ ] Add the fields CoCiP needs (prototype: geopotential, vertical velocity, u and v wind, specific cloud ice water content, TOA net solar and outgoing longwave radiation)
- [ ] Write the `weather` table, partitioned by date

**Deliverables:** `weather` Parquet for every study day; download script and conversion
job; data dictionary section; a test showing a known point gets the same key in both tables.

## Person 3: Contrail modeling and mitigation (owner to be named)

Goal: predicted persistent contrails, their climate forcing, and altitude-change trade-offs.

Prototype: `stream_worker.py` interpolates temperature and humidity to every position and
applies the Schmidt–Appleman and ice-supersaturation tests at the flown altitude and at
±2,000 and ±4,000 ft; `finalize_stream.py` sums time in favorable air per flight segment;
`model.py` runs CoCiP (energy forcing) and Poll–Schumann (fuel) on 28 cruise sections and
altitude alternatives for the top three.

- [ ] Decide how flights meet weather: the `grid_key` join in this repo's contract, or per-position interpolation as in the prototype; record it in `docs/decisions.md`
- [ ] List the inputs CoCiP needs and pass requirements to Persons 1 and 2
- [x] Aircraft type source: `aircraft_types` from the flights stage (OpenSky aircraft database, January 2024)
- [ ] Join `flights` and `weather`; report join coverage (share of flight points that find weather)
- [ ] Apply the formation (Schmidt–Appleman) and persistence (ice supersaturation) criteria
- [ ] Test CoCiP (via `pycontrails`) on a handful of flights; decide whether it runs per flight inside Spark or on a filtered subset
- [ ] Propose the climate metric for the team to agree (prototype: energy forcing per cruise section)
- [ ] Build altitude scenarios: shift flagged segments up or down, re-run the criteria and forcing
- [ ] Estimate the fuel change per scenario; report forcing avoided against extra fuel

**Deliverables:** `contrail_candidates` table with baseline and scenario rows; join-coverage
report; short methods note on criteria, model settings and assumptions.

## Person 4: Validation, scalability and visualization (owner to be named)

Goal: evidence that predictions are plausible, that the pipeline scales, and a way to see the results.

Prototype: `scaling.py` and `experiments.py` (benchmarks, `results/spark_benchmarks.csv`),
`dashboard.py` (Streamlit and Plotly), `report.py` (offline HTML report), `check_stream.py`
(stream restart test), `live_feed.py`, `forecast.py` and `replay_feed.py` (streaming demo
with OpenSky's live API and NOAA GFS forecasts).

- [ ] Inspect OpenContrails: what a record is, coverage, dates, cadence; document in `docs/data_dictionary.md`
- [ ] Settle validation dates: OpenContrails labels cover April 2019 to April 2020 and ADSB.lol starts February 2023, so they never overlap. Options: another satellite product, OpenSky's Trino database for 2019–2020 flights, or validation without satellite labels
- [ ] Resolve the "five-minute interval" question (possibly GOES-East's five-minute US scans)
- [ ] Define the `observed_contrails` schema in `docs/schemas.md`
- [ ] Design the predicted-versus-observed comparison, allowing for drift, observation timing and incomplete detection
- [ ] Run the comparison wherever dates overlap; report agreement metrics
- [ ] Confirm cluster access and define the benchmark plan (the prototype's benchmarks ran on one laptop)
- [ ] Benchmark every stage at two hours, one day and seven days; keep results in `benchmarks/`
- [ ] Build the dashboard in `dashboard/`: flight tracks, favorable regions, predicted against observed, mitigation trade-offs
- [ ] Support Person 3 on mitigation scenarios

**Deliverables:** validation report; benchmark tables and plots; dashboard; `observed_contrails` table.

## Everyone

- [ ] Fill in your section of `docs/data_dictionary.md` from a real sample
- [ ] Review and sign off on `docs/schemas.md` and `configs/project.yaml`
- [ ] Record decisions in `docs/decisions.md`
- [ ] Send Siddhi your GitHub username for collaborator access, and add it to the README team table
- [ ] Answer within two days when someone proposes a change to shared code

## Milestones

Target dates are not set; the integration deadline is an open decision.

| # | Milestone | Owners | Done when | Status |
|---|---|---|---|---|
| 1 | Dataset inspection | All | Every section of `docs/data_dictionary.md` is filled in from a real sample | Flights done |
| 2 | Dates and region | 1, 2, 4 | Dates and box recorded in `docs/decisions.md` | Proposed, awaiting sign-off |
| 3 | Shared contracts | All | Region, UTC timestamps, pressure levels, sampling interval and schemas signed off | Open |
| 4 | Two-hour end-to-end run | 1, 2, 3 | Two hours of flight and weather data matched; join coverage checked; first contrail candidates | Open |
| 5 | Scale-up and validation | All | One day, then seven days; validation where possible; benchmarks recorded | Open |
