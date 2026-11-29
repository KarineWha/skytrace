# SkyTrace: remaining work plan

*Drafted 2026-11-29. It compares the design doc "Pipeline Design & Team Plan (US Midwest)" (Nov 17) with the repo at `e8d788d`. Code freeze is assumed for Thu Dec 10 and submission around Dec 14; confirm the real deadline (D13).*

## 1. Status against the design

| Design item | Status | Where / what's missing |
|---|---|---|
| S1 Extract flights | Partial (different source) | `flights/adsblol.py` reads ADSB.lol, not OpenSky Trino. Days come from config, not `--start/--end`. **`callsign` is always null**, so airline comes only from BTS (55% of segments). |
| S2 Download weather | Partial | `weather/era5.py` reads ARCO-ERA5 with met every 6 h. **Bug:** `Era5Request.from_config` assumes one unbroken date range. |
| S3 Clean / build flights | Mostly done | `flights/transform.py`, `aircraft.py`, `routes.py`. Missing: a per-flight `silver/flights` table (`ps_aircraft_type`, `type_imputed`, `dep/arr`, `cruise_alt_m`). **Bug:** `routes.bts_months` would fetch every month between the first and last study days. |
| S4 Reshape weather | Partial | `weather/slabs.py` holds T and q only. There is no `era5_points` and no per-day `met_cubes` (D 00:00 → D+1 12:00). The config's two level lists disagree: 8 levels in `grid`, 9 in `weather`. |
| S5 Match + screen | Done, different method | `modeling/matching.py`, `screening.py`. Interpolates weather on the workers. No humidity scaling. `flight_screening` lacks `pcr_km`, `pcr_fraction` and `is_candidate`. |
| S6 CoCiP + fuel | Partial | `modeling/cocip.py` runs on one machine, one section at a time, on 28 sections. No `applyInPandas`, no `cocip_waypoint`, and CoCiP has never been timed. |
| S7 Altitude scenarios | Partial | Covers the top 3 only and shifts the whole section, not just the contrail-forming parts. No net EF-vs-CO₂ comparison. |
| S8 Analytics | Partial | `validation/summaries.py` summarizes time in contrail-prone air only. No `agg_*` tables, no `analytics/sql/`, no breakdown by month, airline or condition. |
| S9 Dashboard | Partial | 6 pages exist. Missing: KPI overview, contrail-frequency map with EF-coloured tracks, top flights by EF. |
| S10 Benchmark harness | Not done | Only the screening is benchmarked, with 2 repeats and no shuffle bytes. There is no `gold/benchmarks`. |
| Contracts | Partial | `docs/schemas.md` covers `flights` and `flight_routes`, plus stale drafts. No StructTypes and no golden-sample generator. |
| Platform | Partial | No CI, no lock file, no cluster run. `common/spark.py` sets `PYSPARK_PYTHON` to the driver's Python, which must be overridden on YARN. |
| E1–E3 | Seed only | Local runs at 1/3/7 days and 1–2 cores, plus 2 data layouts. |
| E4–E8 | Not done | |

## 2. Decisions for the Monday Nov 30 sync

| # | Decision | Recommendation |
|---|---|---|
| D1 | Scope | **4 seasonal weeks of 2024:** Jan 15–21, Apr 15–21, Jul 15–21, Oct 14–20. Tiers: 1 day, 1 week, 4 weeks. A full year is about 146 GB of flight data and about 0.8–4 TB of ARCO data, so it can't be done in time; say so in the report. |
| D2 | Region | Switch to the 12-state box (36–49.5°N, 104.1–80.5°W). The download size is the same. Keep `configs/golden_east.yaml` for the parity tests. |
| D3 | Flight source | ADSB.lol, final. Write up the missing callsigns as a limitation. |
| D4 | Weather | ARCO with 6-hourly met. Submit CDS hourly requests in parallel and use them only if they land by Dec 4. |
| D5 | Matching | Keep interpolating on the workers. Build `era5_points` and a broadcast join only as the E4/E7 variants. |
| D6 | Layout / naming | Don't move folders. **Rename the tables to the design's names**: the repo's `flights` is the design's `waypoints`, and the repo's `waypoints` is the design's `waypoint_met`. Write outputs to `silver/` and `gold/`. Add `contracts/`, `bench/harness.py`, `analytics/sql/` and `--start/--end/--tier/--run-id`. |
| D7 | CoCiP sizing | On Tue Dec 1, measure seconds per flight and count candidates. If candidates × s/flight ÷ cores > 8 h, model every candidate in the golden week plus a stratified sample of the other weeks. |
| D8 | Humidity scaling | Apply pycontrails `ExponentialBoostLatitudeCorrectionHumidityScaling` once, in the met cubes. Build the slabs from those cubes so the screening and CoCiP see identical humidity. |
| D9 | Climate metric | EF (J) per flight. For the one net comparison, convert CO₂ with AGWP100 and state the conversion (check the figure first). |
| D10 | Validation | Drop satellite validation, since OpenContrails never overlaps these dates. Use instead: E7 agreement with pycontrails, 1 h vs 6 h weather sensitivity, the share of contrails reaching the domain edge, and a comparison with published EF concentration (Teoh et al. 2020/2022; check both). |
| D11 | Ownership | The design gives flights to Amala and CoCiP to Siddhi, but Siddhi built `flights/` and Amala wrote the CoCiP prototype. **Option A (recommended):** swap them, so Siddhi keeps flights and Amala takes CoCiP. **Option B:** follow the design, at 1–2 days of ramp-up each. Below, **FL** means the flights owner and **MO** the modeling owner. |
| D12 | Workflow | Use pull requests with one reviewer from another workstream for `contracts/`, `configs/`, `common/`, `run_pipeline.py` and `schemas.md`. Commits to your own folder can go straight to `main` once CI passes. Add CI. |
| D13 | Deadline | Confirm it. |

## 3. Week-by-week plan

**Checkpoint 2 (CP2):** the golden week runs end to end on the cluster, CoCiP included, with gold tables feeding the dashboard, by **Fri Dec 4**.

### W3: Mon Nov 30 – Sun Dec 6

**Simranjeet (critical path)**
1. **Mon. Rename PR (D6).**
   - Change every job, summary, report and check module, `run_models.py`, the dashboard and the tests, plus the `silver`/`gold` paths in `config.py`.
   - Merge it Monday night, before anyone branches.
2. **Mon–Tue. Contracts.**
   - Create `src/skytrace/contracts/schemas.py` (StructTypes) and `golden.py` (synthetic sample generator), plus `tests/test_contracts.py`.
   - Regenerate `docs/schemas.md` from them.
3. **Mon–Tue. Date and tier options.**
   - Create `src/skytrace/common/cli.py` (`--start/--end/--tier/--run-id`).
   - Add `tiers:` and `spark_profiles:` to the config, and create `configs/cluster.yaml`.
4. **Mon–Tue. Cluster environment (highest risk).**
   - Create `scripts/pack_env.sh` (conda-pack: Python 3.12, pycontrails 0.66.1), `scripts/submit.sh` (`--archives`, `--py-files`, `spark.pyspark.python`, event log) and `requirements-lock.txt`.
   - Fix the `PYSPARK_PYTHON` default.
   - Done when a smoke job imports pycontrails on 1 and on 4 executors. If that fails by Tue night, move to GCP Dataproc in us-central1.
5. **Wed.** Write `scripts/stage_data.sh` to copy the data to HDFS or GCS.
6. **Wed–Thu.** Run the pipeline through screening on YARN. Done when the counts match the laptop run.
7. **Wed–Fri. Benchmark harness.**
   - Create `src/skytrace/bench/harness.py`: wall time, input rows and shuffle bytes from the Spark REST API, one row per stage into `gold/benchmarks`.
   - Create `jobs/run_experiment.py` (3 repeats, median).
8. **Fri.** Add CI in `.github/workflows/ci.yml`: ruff, non-Spark tests, contract tests.

**Karine (weather + matching)**
1. **Mon. Downloads.**
   - Submit CDS hourly requests for the 4 weeks.
   - Start ARCO 6-hourly downloads for the Apr, Jul and Oct weeks, using one config per week (`configs/weeks/*.yaml`).
2. **Mon–Tue.** Make `weather/era5.py` handle separate date blocks, with tests.
3. **Tue–Wed. Humidity scaling (D8).**
   - Create `weather/humidity.py` and `weather/met_cubes.py`, plus `jobs/build_met_cubes.py`: one humidity-scaled cube per day, D 00:00 → D+1 14:00.
   - Rebuild the slabs from the scaled cubes.
   - Done when a test shows the screening's humidity matches CoCiP's to within 1e-6.
4. **Wed–Thu.** Add `pcr_minutes`, `pcr_km`, `pcr_fraction` and `is_candidate` to `flight_screening`.
5. **Fri.** Screen the golden week on the cluster with Simranjeet.

**FL (flights owner)**
1. **Mon.** Download the 21 extra ADSB.lol days (about 8.4 GB) and check them against the six known missing days.
2. **Mon–Tue.** Make `routes.bts_months` take a list of days. Switch the flight and route jobs to `--start/--end/--tier`.
3. **Tue–Thu. Per-flight table.**
   - Create `flights/ps_types.py`: map aircraft types to ones Poll–Schumann supports, with size-class fallbacks and a `type_imputed` flag.
   - Create `jobs/build_flight_table.py` → `silver/flights`.
4. **Thu–Fri.** Create `jobs/data_quality.py` → `gold/agg_data_quality`: counts per day, gaps, % imputed, % route-matched, coverage map.
5. **Fri–Sun.** Build the 1-day, 1-week and 4-week tiers on the cluster and screen the 4 weeks (**CP3**).

**MO (modeling owner)**
1. **Tue. CoCiP timing (D7).** Seconds per flight run singly and as 100 flights in one batch, peak memory, and the candidate count.
2. **Tue–Thu. Distributed CoCiP.**
   - Create `modeling/cocip_udf.py` (`to_flight`, a weather cache on each executor, one batched `Cocip.eval` per group).
   - Create `jobs/run_cocip.py` (`applyInPandas` by date and bucket) → `gold/cocip_waypoint` and `gold/cocip_flight`, including a `reached_domain_edge` flag.
   - Done when it matches the parity flight to within 0.03 GJ.
3. **Fri.** Run CoCiP on golden-week candidates on the cluster (**CP2**).
4. **Sat–Sun. Scenarios.**
   - Create `modeling/altitude_scenarios.py`: shift only the contrail-forming cruise segments, ±2k/±4k ft, within FL280–410.
   - Create `jobs/run_scenarios.py` for the top 10% of flights by EF.

### W4: Mon Dec 7 – Sun Dec 13 (code freeze Thu Dec 10)

**Simranjeet**
- **Mon–Tue. Analytics.**
  - Create `analytics/sql/`: top flights, cumulative EF (top 1/5/10%), and breakdowns by route, month, hour, altitude band, condition and airline.
  - Create `jobs/build_analytics.py` → `gold/agg_*`.
- **Mon–Wed. E1 and E2.**
  - E1: 1 day / 1 week / 4 weeks, plus 12 weeks of screening only if on GCP.
  - E2: 2 / 4 / 8 (/16) executors.
  - 3 repeats each, median.
- **Mon–Thu. Dashboard rewrite.** The design's 5 pages, reading only `gold/agg_*` and `gold/benchmarks`.
- **Thu–Sun.** Write the scalability section and collect everyone's benchmark rows.

**Karine**
- **Mon–Tue.** Create `jobs/build_era5_points.py` (the long-format weather table).
- **Tue–Wed. E4.** Compare interpolation with the broadcast, sort-merge and bucketed joins.
- **Tue–Wed. E7.** Create `jobs/compare_pycontrails.py`: 100 flights, flag agreement % and runtime, plus 1 h vs 6 h weather.
- **Thu.** Create `jobs/issr_maps.py` → `gold/agg_issr_freq`, and report the share of contrails reaching the domain edge.
- **Fri–Sun.** Write the weather and matching section.

**FL**
- **Mon–Wed.**
  - E3: partition layout.
  - E6: CSV vs Parquet+snappy vs Parquet+zstd.
- **Mon.** Sensitivity check on imputed aircraft types.
- **Thu–Sun.** Write the data section.

**MO**
- **Mon–Tue.** CoCiP on the 4-week candidates (or the D7 sample), then the top-10% scenarios.
- **Tue–Wed.**
  - E5: how weather is loaded for CoCiP.
  - E8: flights per CoCiP group.
- **Wed–Thu.** Trade-off analysis and the D9 net comparison against published EF figures.
- **Fri–Sun.** Write the modeling section.

**Experiment priority if time runs short:** E1, E2, E5 and E7 first, then E4 and E8, then E3 and E6.

## 4. Top risks

1. **No cluster or environment by Dec 1.** Fall back to Dataproc on Dec 2. If that also fails, run E1 and E2 on `local-cluster` and label them as such.
2. **CoCiP throughput is unknown.** Measure it Tue and apply the D7 sampling rule. Batch flights per group, and watch executor memory.
3. **Date bugs with separate weeks** (`Era5Request`, `bts_months`, `eligible_window`). Fix them in W3, and use per-week configs until then.
4. **The rename breaks work in progress.** Merge it first. Keep the parity tests on `golden_east.yaml` with `humidity_scaling: none`.
5. **Humidity scaling changes every count.** Re-baseline once and record both sets of values in `docs/decisions.md`.
6. **CDS queue and ERA5 volume.** Stay on 6-hourly ARCO data and state the limitation.
7. **Noisy timings on a shared cluster.** 3 repeats, median, fixed executor sizes.
8. **pycontrails version drift.** 0.63.5 vs 0.66.1 already changed one flight from 817 to 4,208 GJ. Pin the version and use one packed environment everywhere.
9. **Hugging Face limits on ADSB.lol downloads.** Mirror the 28 days to HDFS or GCS and record their SHA-256.
10. **Ownership confusion.** Settle D11 Monday and update the README and `docs/decisions.md`.
