# SkyTrace

**Large-scale contrail detection and climate impact analysis with Apache Spark.**

SkyTrace finds flights likely to leave persistent contrails, estimates how much warming those contrails cause, and tests whether flying 2,000–4,000 ft higher or lower would avoid that warming without burning much extra fuel. Historical flight and weather data are the test bed; the long-term use is climate-aware flight planning with forecast weather.

Big Data course project by Amala Rashmi Kumar, Karine Chen, Siddhi Mhatre and Simranjeet Singh. Scope comes from the [November 2026 meeting minutes](docs/SkyTrace_Meeting_Minutes_and_Project_Scope.pdf).

## Contents

- [Where things stand](#where-things-stand)
- [How the pipeline fits together](#how-the-pipeline-fits-together)
- [Getting started](#getting-started)
- [Repository layout](#repository-layout)
- [The flights stage](#the-flights-stage)
- [The prototype](#the-prototype)
- [Shared contracts](#shared-contracts)
- [Decisions waiting for sign-off](#decisions-waiting-for-sign-off)
- [How we work](#how-we-work)
- [Data sources and credits](#data-sources-and-credits)

## Where things stand

*Last updated November 25, 2026.*

The whole pipeline already runs end to end in [prototype/](prototype/) for January 15–21, 2024: flight data, weather, contrail screening, CoCiP climate impact, altitude scenarios, Spark benchmarks, dashboard and report. The `src/skytrace/` package is the same work split into the four workstreams, with shared contracts and tests; the flight stage is the first part moved over.

| Workstream | Owner | GitHub | In `prototype/` | In `src/skytrace/` |
|---|---|---|---|---|
| 1. Flight data | Siddhi Mhatre | siddhimh | Done | **Done.** Download, cleaning, segmentation, grid keys, the `flights` table, aircraft types, and airline, flight number and airports from BTS (`flight_routes`); all match the prototype exactly. Next: a run from raw downloads, then the cluster |
| 2. Weather data | _to be named_ | | Done (`weather.py`) | To move over: `weather` table with `grid_key` |
| 3. Modeling and mitigation | _to be named_ | | Done (`stream_worker.py`, `model.py`) | To move over, after deciding join versus interpolation |
| 4. Validation, scaling, dashboard | _to be named_ | | Done (`scaling.py`, `dashboard.py`, `report.py`); no satellite validation for 2024 | To move over; see the satellite date gap below |

Task lists and milestones for moving each workstream over are in [docs/workplan.md](docs/workplan.md).

What changed since the minutes:

- **Flight data comes from ADSB.lol, not OpenSky.** OpenSky's public weekly state-vector files were removed in November 2026, and they only covered Mondays of 2017–2022. ADSB.lol has every day from February 2023 to August 2026.
- **Proposed study setup:** January 15–21, 2024, seven consecutive days, in the eastern half of the original box (36–46°N, 90–80°W), at or above 7,000 m. A one-day pilot ranked this box first; see [decisions.md](docs/decisions.md) 1 and 2.
- **OpenContrails cannot validate these dates.** Its labels cover April 2019 to April 2020, which never overlaps ADSB.lol. Person 4 needs another plan (see the work plan).

## How the pipeline fits together

```mermaid
flowchart LR
    A[ADSB.lol positions] --> B[flights<br/>Parquet + grid keys]
    C[ERA5 pressure levels] --> D[weather<br/>Parquet + ice RH + grid keys]
    B --> E[Join on grid key]
    D --> E
    E --> F[Formation and<br/>persistence criteria]
    F --> G[Climate impact<br/>CoCiP]
    G --> H[Altitude scenarios<br/>forcing vs fuel]
    I[Satellite contrail<br/>observations] --> J[Validation]
    F --> J
    H --> K[Dashboard and<br/>Spark benchmarks]
    J --> K
```

Each flight position is matched to the weather at its time, place and pressure level. Contrails form when the air is cold and humid enough (Schmidt–Appleman criterion) and persist when it is supersaturated with respect to ice. CoCiP, from the `pycontrails` library, turns persistent contrails into energy forcing; the Poll–Schumann model gives fuel burn for each altitude scenario.

| Dataset | What it provides | Used by |
|---|---|---|
| [ADSB.lol](https://github.com/adsblol/globe_history_2024) daily positions | Aircraft address, time, position, barometric altitude, ground speed, track, vertical rate; about 400 MB per day worldwide | Person 1 |
| [OpenSky aircraft database](https://opensky-network.org/data/aircraft) | Aircraft type and registration per address | Persons 1 and 3 |
| [ERA5](https://cds.climate.copernicus.eu/datasets/reanalysis-era5-pressure-levels) pressure levels and radiation | Temperature, humidity, wind and other fields on a 0.25° grid | Person 2 |
| [BTS on-time performance](https://transtats.bts.gov/) | Actual US domestic flights with tail numbers, for airport pairs | Person 1 |
| [OpenContrails](https://arxiv.org/abs/2304.02122) | Labelled contrails in GOES-16 satellite images, April 2019 to April 2020 | Person 4 |

What each dataset actually contains is in [docs/data_dictionary.md](docs/data_dictionary.md).

## Getting started

Needs Python 3.10 or newer and Java 17 or 21 (for Spark). If `pip install` fails with "No space left on device", the pyspark package ran out of temporary space: point `TMP` and `TEMP` at a drive with a few GB free and retry.

```bash
git clone https://github.com/siddhimh/skytrace.git
cd skytrace
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev]"            # add ,weather or ,modeling for your workstream
pytest                             # Spark tests skip themselves if Java is missing
```

Build the `flights` table for the study days in `configs/project.yaml`:

```bash
python -m skytrace.flights.adsblol --config configs/project.yaml             # downloads to data/raw/adsblol
python jobs/build_flights.py --master "local[2]" --input data/raw/adsblol --output data/processed
python -m skytrace.flights.aircraft --flights data/processed/flights --out data/processed/aircraft_types.csv
python -m skytrace.flights.routes --config configs/project.yaml              # BTS month + registry, ~120 MB
python jobs/build_routes.py --master "local[2]" --flights data/processed/flights --output data/processed
```

The flights job writes `data/processed/flights/date=YYYY-MM-DD/` and `data/processed/flights_report.json`; the routes job writes `data/processed/flight_routes/`, `airport_pairs.csv` and `routes_report.json`. On a cluster, run the same job with `spark-submit` and HDFS paths; the usage line is at the top of [jobs/build_flights.py](jobs/build_flights.py).

**Windows:** Spark reads Parquet without extra setup but needs Hadoop's `winutils.exe` and `hadoop.dll` (with `HADOOP_HOME` set) to write it. WSL, macOS, Linux and the cluster need nothing extra.

## Repository layout

```
configs/project.yaml        shared settings: region, study days, pressure levels, flight rules
docs/
  workplan.md               task lists and milestones per workstream
  decisions.md              decision log
  schemas.md                table contracts between workstreams
  data_dictionary.md        what each dataset actually contains
src/skytrace/
  common/grid.py            grid_key reference implementation (shared)
  flights/                  Person 1
    adsblol.py              download daily ADSB.lol files
    transform.py            Spark cleaning, thinning, segmentation, grid keys
    aircraft.py             aircraft type lookup
    routes.py               airline, flight number and airports from BTS
    session.py              Spark session settings for the flight jobs
  weather/                  Person 2 (empty)
  modeling/                 Person 3 (empty)
  validation/               Person 4 (empty)
jobs/build_flights.py       Spark entry point for the flights table
jobs/build_routes.py        Spark entry point for the flight_routes table
tests/                      pytest
prototype/                  end-to-end reference prototype (see "The prototype")
data/                       local data only, git-ignored: raw/, interim/, processed/
```

Person 4 adds `benchmarks/` and `dashboard/` when that work starts. Exploration notebooks go in `notebooks/`, prefixed with your initials.

## The flights stage

[jobs/build_flights.py](jobs/build_flights.py) runs these steps on all study days at once, so a flight crossing midnight UTC keeps one ID:

1. **Standardize.** Lowercase the address, convert feet, knots and ft/min to metres and m/s.
2. **Clean.** Keep valid 6-hex addresses with a position and altitude, airborne, inside the ingest box (west and east candidates together), at or above 7,000 m, on the UTC day of the file.
3. **Thin.** Keep the earliest position per aircraft per 30-second bin.
4. **Clip** to the study region.
5. **Segment.** Start a new flight after a gap over 30 minutes, an implied speed over 350 m/s, or an altitude change over 1,000 m in 30 s. `flight_id` is `<icao24>_<epoch seconds of the first position>`.
6. **Key.** Add ISA pressure, nearest pressure level, `grid_key` and the `date` partition.

The report records the rows left after every step, the sampling interval before thinning, and aircraft and position density per candidate subregion. Columns are listed in [docs/schemas.md](docs/schemas.md).

ADSB.lol has no flight numbers, so [jobs/build_routes.py](jobs/build_routes.py) adds them afterwards in a `flight_routes` table, one row per `flight_id`. It looks up each aircraft's tail number in the OpenSky aircraft database, then finds the BTS on-time record of that tail number whose wheels-off to wheels-on time covers the whole segment, giving airline, flight number, origin and destination. Only US domestic airline flights are in BTS, so cargo, international and private flights stay unmatched.

On the prototype's January 15–21, 2024 inputs the stage gives 4,217,704 positions from 11,476 aircraft in 62,196 flight segments, identical to the prototype down to each position's flight ID. 34,444 of the segments (55%) get a route, again the same segments and airports as the prototype. To repeat that check, copy the prototype's `data/` and `results/waypoints/` into `prototype/` (see below), then run `SKYTRACE_PROTOTYPE_DIR=prototype pytest tests/test_prototype_parity.py` (about two minutes).

## The prototype

[prototype/](prototype/) is a working end-to-end version of the whole project (originally shared as `skytrace-codex`), built as one folder of scripts. It covers January 15–21, 2024 in the eastern box and is the reference for porting each workstream into this repo. Open [prototype/SkyTrace.html](prototype/SkyTrace.html) for its results report, or run `streamlit run dashboard.py` inside `prototype/` with its own `requirements.txt`.

Its code, docs, report and small result tables (about 5 MB) are in git. Its inputs (`prototype/data/`, 270 MB) and per-position table (`prototype/results/waypoints/`, 160 MB) are not: copy them in from the original `skytrace-codex` zip. Everything except rerunning the pipeline, the dashboard's track view and the parity test works without them.

| Prototype file | What it does | Belongs to | Status here |
|---|---|---|---|
| `tracks.py` | Downloads ADSB.lol, filters and thins positions | Person 1 | Ported (`adsblol.py`, `transform.py`) |
| `finalize_stream.py` | Flight segments; daily, hourly and corridor summaries | Persons 1 and 3 | Segments ported; summaries not yet |
| `metadata.py` | Aircraft types from OpenSky | Person 1 | Ported (`aircraft.py`) |
| `routes.py` | Airport pairs from BTS records | Person 1 | Ported (`routes.py`, `jobs/build_routes.py`); also keeps airline and flight number |
| `pipeline.py` | One-day region pilot | Persons 1 and 2 | Flight counts ported |
| `weather.py` | ERA5 download from Google's ARCO-ERA5 | Person 2 | Not yet |
| `stream.py`, `stream_worker.py` | Spark streaming; interpolates weather to each position and applies the contrail tests | Persons 2 and 3 | Not yet |
| `model.py` | CoCiP energy forcing, Poll–Schumann fuel, altitude scenarios | Person 3 | Not yet |
| `scaling.py`, `experiments.py` | Spark benchmarks | Person 4 | Not yet |
| `dashboard.py`, `report.py` | Streamlit dashboard, HTML report | Person 4 | Not yet |
| `live_feed.py`, `forecast.py`, `replay_feed.py`, `check_stream.py` | Live and replayed streaming demo with OpenSky and GFS forecasts | Person 4 | Not yet |

Two design differences need a team decision before porting the rest:

- **Weather matching.** The prototype interpolates temperature and humidity to each position on the executors and never builds a weather table. This repo's plan is a `weather` table joined on `grid_key`. Interpolation is more precise; the join is simpler to benchmark and validate.
- **Streaming or batch.** The prototype runs matching as Spark Structured Streaming over daily files. This repo's flights job is a batch job; its output could feed either design.

Prototype results for context: about 5% of matched positions were in contrail-favorable air, peaking at 16.4% on January 18. CoCiP ran on 28 cruise sections, with altitude alternatives for the three with the most warming. No satellite labels exist for that week.

## Shared contracts

These let four people work in parallel. Agree any change to one with all four owners before pushing it.

- **Time:** every timestamp is UTC. Spark jobs set `spark.sql.session.timeZone=UTC`; the grid-key code refuses to run otherwise.
- **Grid key:** `<YYYYMMDDHH>_<level_hPa>_<lat_idx>_<lon_idx>`, defined in [src/skytrace/common/grid.py](src/skytrace/common/grid.py): nearest 0.25° grid point, hour floored, barometric altitude converted to the nearest configured pressure level. Spark versions must match it; the flights version is tested against it point by point.
- **Schemas:** column names, types and units for every table are in [docs/schemas.md](docs/schemas.md).
- **Configuration:** region, study days, pressure levels and flight rules live in [configs/project.yaml](configs/project.yaml). Do not hard-code them.

## Decisions waiting for sign-off

Full log in [docs/decisions.md](docs/decisions.md). Proposed and needing everyone's review:

- **1.** Study box 36–46°N, 90–80°W.
- **2.** Study dates January 15–21, 2024.
- **10.** ADSB.lol as the flight source.
- **11.** Flight cleaning and segmentation rules.
- **12.** Matching flights to BTS airline records.
- The `flights` schema changes and the new `flight_routes` table in [docs/schemas.md](docs/schemas.md).

Still open: contrail dataset and validation dates, model inputs and climate metric, weather matching method, cluster availability, owners and integration deadline.

## How we work

Everyone works directly on `main`; there are no other branches and no pull requests. Pushing needs write access to the GitHub repo, so ask Siddhi to add you as a collaborator.

```bash
git pull --rebase    # before you start, and again right before you push
pytest               # must pass before you push
git push
```

- If `git push` is rejected, someone pushed first: run `git pull --rebase`, rerun `pytest`, then push. Never `git push --force` on `main`.
- `main` must always run. Do not push failing tests or half-finished code another workstream imports.
- Commit small and often, one change per commit, so rebases rarely conflict and a bad commit is easy to `git revert`.
- Stay in your own folders: `src/skytrace/<workstream>/`, your job in `jobs/`, your tests. Agree changes to `src/skytrace/common/`, `configs/` or `docs/schemas.md` with all four owners before pushing them, and log them in [docs/decisions.md](docs/decisions.md).
- Develop on the smallest sample that shows the behaviour (two hours), then scale. State the sample size in the commit message.
- Code another workstream depends on goes in `src/` with a test.
- No data files and no credentials in git. `data/` and common data formats are git-ignored; API keys stay in your home directory. The one exception is the prototype's small result tables in `prototype/results/`.
- Write down where each raw file came from and how to download it again, so anyone can rebuild the tables.

## Data sources and credits

- Flight positions: ADSB.lol, ODbL 1.0, via the [juliangehring/adsb-core](https://huggingface.co/datasets/juliangehring/adsb-core) Parquet mirror. Derived flight tables are shared under the same licence.
- Aircraft types: [OpenSky Network](https://opensky-network.org) aircraft database.
- Weather: Copernicus Climate Change Service, ERA5 reanalysis (Hersbach et al., 2020).
- Contrail observations: OpenContrails, Ng et al., 2023.
- Contrail and aircraft performance models: [pycontrails](https://py.contrails.org) (CoCiP, Schumann 2012; Poll–Schumann).
- US routes: Bureau of Transportation Statistics, Reporting Carrier On-Time Performance.
