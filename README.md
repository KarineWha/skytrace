# SkyTrace

A scalable Apache Spark pipeline that identifies flights likely to produce persistent contrails, estimates their climate impact, and tests whether hypothetical altitude changes could reduce warming without excessive extra fuel burn.

Historical flight and weather data give us a baseline for testing these scenarios. The eventual application is climate-aware flight planning using forecast weather.

> **Status: project setup.** Scope comes from the November 2026 team discussion ([minutes](docs/SkyTrace_Meeting_Minutes_and_Project_Scope.pdf)). Several choices are still open; see [Open decisions](#open-decisions). Anything marked *proposed* in this README is a starting point, not a final decision.

## Contents

- [How the pipeline fits together](#how-the-pipeline-fits-together)
- [Team and ownership](#team-and-ownership)
- [Workstream tasks](#workstream-tasks)
- [Milestones](#milestones)
- [Shared contracts](#shared-contracts)
- [Repository layout](#repository-layout)
- [Getting started](#getting-started)
- [How we work](#how-we-work)
- [Data policy](#data-policy)
- [Scope and caveats](#scope-and-caveats)
- [Open decisions](#open-decisions)
- [References](#references)

## How the pipeline fits together

```mermaid
flowchart LR
    A[OpenSky state vectors] --> B[Flight trajectories<br/>Parquet + grid keys]
    C[ERA5 pressure levels] --> D[Weather tables<br/>Parquet + ice RH + grid keys]
    B --> E[Join on grid key]
    D --> E
    E --> F[Formation and<br/>persistence criteria]
    F --> G[Climate impact<br/>CoCiP]
    G --> H[Altitude-change scenarios<br/>forcing vs fuel]
    I[OpenContrails<br/>satellite observations] --> J[Validation]
    F --> J
    H --> K[Dashboard and<br/>Spark benchmarks]
    J --> K
```

Flight points and weather cells are matched by time, location and pressure level. OpenContrails is an independent check on predicted contrail locations; the comparison has to account for contrail drift, observation timing and incomplete detection.

### Datasets

| Dataset | What it provides | Used for | Owner |
|---|---|---|---|
| OpenSky weekly state vectors | Aircraft ID, time, latitude, longitude, altitude, velocity. Nominal 10-second observations for one full day (Monday) per week | Reconstructing historical flight trajectories | Person 1 |
| ERA5 pressure levels | Hourly temperature, humidity, wind and other fields on a 0.25° grid | Deciding whether conditions support contrail formation and persistence | Person 2 |
| OpenContrails | Satellite-based contrail labels or detections (coverage and cadence to be verified) | Comparing predicted and observed contrail locations | Person 4 |
| Supplementary inputs | Aircraft metadata; extra meteorological and radiation fields the chosen model needs | Aircraft performance, fuel use and climate forcing | Person 3 |

One year of weekly samples gives up to 52 sampled Mondays (1,248 hours). That is the proposed scope, chosen to capture seasonal variation and to give enough volume for Spark scaling experiments.

### Study region (proposed)

Midwest United States, bounding box **36°–46° N, 100°–80° W**. It is a candidate because of its major aviation corridors, cruise-altitude traffic, variable atmospheric conditions and GOES-East coverage. It has not been shown to be the best region scientifically. Before fixing it, we compare western and eastern subsets on flight density, frequency of contrail-favorable weather, satellite coverage and data volume. We keep both favorable and unfavorable conditions so we do not select only positive cases.

## Team and ownership

Fill in names and GitHub usernames, then update `.github/CODEOWNERS` to match.

| Workstream | Owner | GitHub | Owns in this repo |
|---|---|---|---|
| 1. Flight Data Engineering | _TBD_ | | `src/skytrace/flights/` |
| 2. Weather Data Engineering | _TBD_ | | `src/skytrace/weather/` |
| 3. Contrail Modeling & Mitigation | _TBD_ | | `src/skytrace/modeling/` |
| 4. Validation, Scalability & Visualization | _TBD_ | | `src/skytrace/validation/`, `benchmarks/`, `dashboard/` |

Shared by everyone: `src/skytrace/common/`, `configs/`, `docs/`. Changes there need review from all four owners.

**Who depends on whom**

- Person 3 cannot start the join until Persons 1 and 2 each deliver a small sample table in the agreed schema. A two-hour sample is the first hand-off.
- Person 4 needs Person 3's contrail candidates for validation, and everyone's jobs for benchmarking.
- Person 4 also supports Person 3 on mitigation evaluation.

## Workstream tasks

Each list runs roughly in order. Tick items off in a PR as they are done.

### Person 1: Flight Data Engineering

Goal: clean, reconstructed flight trajectories as Parquet, keyed for the weather join.

- [ ] Download one sampled day of OpenSky state vectors; document columns, units, coverage and access requirements in `docs/data_dictionary.md`
- [ ] List which sampled Mondays exist, for the date-overlap decision
- [ ] Count flights per candidate subregion (west and east), for the region decision
- [ ] Filter to the bounding box and cruise altitudes
- [ ] Clean: drop duplicates, null positions and altitudes, on-ground points, and physically implausible jumps
- [ ] Reconstruct trajectories: split each aircraft's points into flights on time gaps, assign `flight_id`
- [ ] Measure the actual sampling interval and propose a resampling interval
- [ ] Add pressure, pressure level and `grid_key` using Spark column expressions that match `skytrace.common.grid`
- [ ] Write the `flights` table, partitioned by date

**Deliverables:** `flights` Parquet (two hours, then one day, then multiple weeks); Spark job in `jobs/`; data dictionary section; row counts before and after each cleaning step.

### Person 2: Weather Data Engineering

Goal: ERA5 fields as Parquet with ice-relative humidity, keyed identically to the flight table.

- [ ] Set up Copernicus Climate Data Store access; document account, API key and request limits in `docs/data_dictionary.md`
- [ ] Download a sample (bounding box, cruise pressure levels, one day); document variables, units, grid and file sizes
- [ ] Confirm ERA5 availability for the candidate dates
- [ ] Compute how often contrail-favorable conditions occur per candidate subregion, for the region decision
- [ ] Convert GRIB or NetCDF to Parquet, one row per grid cell, level and hour
- [ ] Compute ice-relative humidity from temperature and humidity; document the formula used
- [ ] Add `grid_key` using the same function and conventions as the flight table (watch the 0–360° versus −180–180° longitude convention)
- [ ] Add any extra fields Person 3 confirms CoCiP needs
- [ ] Write the `weather` table, partitioned by date

**Deliverables:** `weather` Parquet matching every flight sample's dates; download script and conversion job; data dictionary section; a test showing a known point produces the same key in both tables.

### Person 3: Contrail Modeling & Mitigation

Goal: predicted persistent contrails, their climate forcing, and altitude-change trade-offs.

- [ ] List the inputs CoCiP needs (meteorological fields, aircraft type, performance data) and pass requirements to Persons 1 and 2 early
- [ ] Identify a source for aircraft metadata; document it in `docs/data_dictionary.md`
- [ ] Join `flights` and `weather` on `grid_key`; report join coverage (share of flight points that find a weather cell)
- [ ] Apply the formation criterion (Schmidt-Appleman) and the persistence criterion (ice supersaturation)
- [ ] Test CoCiP (via `pycontrails`) on a handful of flights; decide whether it runs per flight inside Spark or on a filtered subset
- [ ] Propose the climate metric (for example, energy forcing per flight) for the team to agree
- [ ] Build altitude scenarios: shift flagged flight segments up or down, re-run the criteria and forcing
- [ ] Estimate the fuel change for each scenario and report forcing avoided against extra fuel

**Deliverables:** `contrail_candidates` table with baseline and scenario rows; join-coverage report; short methods note covering criteria, model settings and assumptions.

### Person 4: Validation, Scalability & Visualization

Goal: evidence that predictions are plausible, that the pipeline scales, and a way to see the results.

- [ ] Inspect OpenContrails: what a record is, coverage, dates, cadence; document in `docs/data_dictionary.md`
- [ ] Resolve the "five-minute interval" question: which dataset it describes, if any
- [ ] Check satellite coverage per candidate subregion and the overlap with OpenSky sampled days
- [ ] Define the `observed_contrails` schema in `docs/schemas.md`
- [ ] Design the comparison of predicted and observed contrails, allowing for drift, observation timing and incomplete detection
- [ ] Run the comparison wherever dates overlap; report agreement metrics
- [ ] Confirm cluster access; define the benchmark plan (data size against runtime, executor count against runtime, partitioning choices)
- [ ] Coordinate benchmarks of every stage at two hours, one day and multiple weeks; keep results in `benchmarks/`
- [ ] Build the dashboard: flight tracks, contrail-favorable regions, predicted against observed, mitigation trade-offs
- [ ] Support Person 3 in evaluating mitigation scenarios

**Deliverables:** validation report; benchmark tables and plots; dashboard; `observed_contrails` table.

### Everyone

- [ ] Inspect a sample of your dataset and fill in your section of `docs/data_dictionary.md`
- [ ] Review and sign off on `docs/schemas.md` and `configs/project.yaml`
- [ ] Record decisions in `docs/decisions.md`
- [ ] Review PRs that touch shared code within two days

## Milestones

Dates are not set; the integration deadline is an open decision. Fill in the target column once agreed.

| # | Milestone | Owners | Done when | Target |
|---|---|---|---|---|
| 1 | Dataset inspection | All | Every section of `docs/data_dictionary.md` is filled in from a real sample | _TBD_ |
| 2 | Dates and region | 1, 2, 4 | Overlapping dates confirmed; west and east subregions compared; bounding box and year recorded in `docs/decisions.md` | _TBD_ |
| 3 | Shared contracts | All | Region, UTC timestamps, pressure levels, sampling interval and schemas signed off | _TBD_ |
| 4 | Two-hour end-to-end run | 1, 2, 3 | Two hours of matched flight and weather data joined; join coverage checked; first contrail candidates produced | _TBD_ |
| 5 | Scale-up and validation | All | One full day, then multiple sampled weeks; validation run where satellite data overlap; benchmarks recorded | _TBD_ |

## Shared contracts

These are the agreements that let four people work in parallel. They are drafts until milestone 3.

- **Time:** every timestamp is UTC.
- **Grid key:** `<YYYYMMDDHH>_<level_hPa>_<lat_idx>_<lon_idx>`, defined in [`src/skytrace/common/grid.py`](src/skytrace/common/grid.py). Flight points snap to the nearest 0.25° ERA5 grid point, the hour is floored, and barometric altitude converts to the nearest configured pressure level. That file is the reference implementation; Spark jobs use native expressions and must match it.
- **Schemas:** column names, types and units for each table are in [`docs/schemas.md`](docs/schemas.md).
- **Configuration:** bounding box, pressure levels and paths live in [`configs/project.yaml`](configs/project.yaml). Do not hard-code them in jobs.

## Repository layout

```
skytrace/
├── README.md
├── pyproject.toml
├── configs/
│   └── project.yaml            # region, levels, paths (shared)
├── docs/
│   ├── SkyTrace_Meeting_Minutes_and_Project_Scope.pdf
│   ├── data_dictionary.md      # what each dataset actually contains
│   ├── schemas.md              # table contracts between workstreams
│   └── decisions.md            # decision log and open items
├── src/skytrace/
│   ├── common/                 # grid keys, shared helpers (all)
│   ├── flights/                # Person 1
│   ├── weather/                # Person 2
│   ├── modeling/               # Person 3
│   └── validation/             # Person 4
├── jobs/                       # spark-submit entry points
├── notebooks/                  # exploration; prefix with your initials
├── benchmarks/                 # Spark benchmark configs and results (Person 4)
├── dashboard/                  # visualization app (Person 4)
├── tests/
└── data/                       # local only, git-ignored
```

## Getting started

Requires Python 3.10 or newer and Java (for local Spark).

```bash
git clone <repo-url>
cd skytrace
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e ".[dev]"          # add ,weather or ,modeling for your workstream
pytest
```

Extras: `weather` installs the ERA5 tooling (`xarray`, `netcdf4`, `cdsapi`); `modeling` installs `pycontrails`.

Local data goes under `data/raw`, `data/interim` and `data/processed`. For cluster runs, override the paths in `configs/project.yaml`.

## How we work

- `main` is protected and always runnable. No direct pushes.
- One branch per task, named `<workstream>/<short-description>`, for example `flights/trajectory-split` or `weather/rh-ice`.
- Open a PR early. One approval to merge; changes to `common/`, `configs/` or `docs/schemas.md` need approval from all four owners.
- Track tasks as GitHub issues labelled `flights`, `weather`, `modeling`, `validation` or `shared`. The checklists above are the initial issue list.
- Develop on the smallest sample that shows the behaviour (two hours), then scale. State the sample size in every PR.
- Notebooks are for exploration. Anything another workstream depends on moves into `src/` with a test.

## Data policy

- No data files in git. `data/` and common data formats are git-ignored.
- No credentials in git. The Copernicus API key stays in your own `~/.cdsapirc`.
- Document where each raw file came from and how to re-download it, so anyone can rebuild the tables.
- Check each dataset's license and citation requirements before publishing results; note them in `docs/data_dictionary.md`.

## Scope and caveats

- Results describe **sampled flights on sampled days**, not total annual aviation impact.
- One year of weekly samples is a proposed scope, not a requirement.
- The Midwest bounding box is an engineering starting point.
- Satellite observations alone do not establish which flight made a contrail, or its climate forcing.
- The "five-minute update interval" mentioned in discussion needs clarification and should not be assumed to describe the OpenSky data.

## Open decisions

Tracked in [`docs/decisions.md`](docs/decisions.md).

- Final bounding box and study year
- Exact contrail dataset and the five-minute cadence
- Satellite overlap with the chosen flights and dates
- Model inputs and climate metric
- Cluster availability
- Named owners and integration deadline

## References

- OpenSky Network scientific datasets: <https://opensky-network.org>
- ERA5 hourly data on pressure levels (Copernicus Climate Data Store): <https://cds.climate.copernicus.eu/datasets/reanalysis-era5-pressure-levels>
- OpenContrails (Ng et al., 2023): <https://arxiv.org/abs/2304.02122>
- pycontrails, including CoCiP: <https://py.contrails.org>
- Internal: SkyTrace Implementation Plan, November 3, 2026
