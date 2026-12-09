# Testing and reliability

SkyTrace is tested on the data we have: ADSB.lol flights and ERA5 weather for one region (36–46°N, 90–80°W) and one week (January 15–21, 2024). No live feed is needed for any of the results below. "Testing" here covers three different things, and it helps to keep them apart:

| Kind | Question it answers | Status |
|---|---|---|
| 1. Software tests | Does each piece of code do what it should? | **Done.** 47 automated tests pass. |
| 2. Reliability tests | Does the pipeline give the same, complete answer when it is rerun, restarted or fed data in pieces? | **Done** on the archived week. |
| 3. Scientific validation | Do the predicted contrails match contrails seen by satellite? | **Not possible with our dates.** A stated limitation, not a missing test. |

## 1. Software tests (pytest)

Run from the repository root:

```bash
pip install -e ".[science,dev]"
pytest -q
```

Result: **47 passed, 1 skipped** in about 30 seconds. The skipped module is the prototype comparison (section 2), which needs data files that are not in git.

| Test file | Tests | What it checks |
|---|---|---|
| `test_grid.py` | 7 | Grid key: lat/lon snap to the nearest 0.25°, pressure levels, UTC hour, key format |
| `test_flights_transform.py` | 12 | Cleaning funnel, 30-second thinning, flight segmentation (gap, speed, climb), flights crossing midnight, end-to-end flight build on Spark |
| `test_flights_routes.py` | 6 | BTS airline matching, including the missing daylight-saving hour and one-to-one tail numbers |
| `test_weather.py` | 3 | ERA5 request covers the whole week; daily weather slabs interpolate correctly |
| `test_screening.py` | 3 | Contrail tests: persistence needs air that is both cold and ice-supersaturated; altitude shifts and missing weather are flagged correctly |
| `test_modeling_selection.py` | 4 | Which flight sections CoCiP can model, and the time window that leaves room for a contrail's lifetime |
| `test_cocip_spark.py` | 2 | CoCiP on Spark gives the same totals as pycontrails' own summary; a flight that fails keeps its error instead of crashing the job |
| `test_summaries.py` | 3 | Daily and route summaries |
| `test_pilot.py` | 3 | Region pilot counts and ranking |
| `test_streaming.py` | 3 | Streaming input filtering, atomic file publishing (no partial or overwritten files), duplicate removal |

Spark tests skip themselves when Java is missing. Weather, screening and pilot tests skip without the `science` install option.

## 2. Reliability tests

These run on the real archived week, not on toy data.

**Restart test: nothing lost, nothing repeated.** `python jobs/check_stream_restart.py --master "local[2]"` delivers 2,000 real positions to the streaming job, stops it, restarts it with the same checkpoint, and delivers 2,000 more. Result in `restart_test.json`: 4,000 rows out, 4,000 unique. This shows Spark's checkpoint gives exactly-once file processing after a crash.

**Full replay.** The whole week (4,217,730 cruise positions) was fed through the streaming job as 7 micro-batches, one per day. It produced the same screening results as the batch job. Progress for each batch is in `stream_progress.json`.

**Parity with the original prototype.** `SKYTRACE_PROTOTYPE_DIR=prototype pytest tests/test_prototype_parity.py` (10 tests, about 4 minutes) checks that the Spark pipeline matches the original single-machine prototype for every flight ID, contrail flag, summary, route, the region pilot and the CoCiP flight selection. It needs `prototype/data/` and `prototype/results/waypoints/` from the original `skytrace-codex` zip.

**CoCiP on Spark matches CoCiP on one machine.** Fuel matches exactly and warming to within 0.003%, for 1,130 flights and 416 altitude reruns, with 0 errors.

**Consistency checks on the outputs.** `python -m skytrace.validation.checks` stops on the first failure. It checks that:
- every position is inside the study region and at or above 7,000 m;
- the daily counts add up to the total, and the region pilot's parts add up to the combined box;
- the benchmark runs processed the same number of positions as the pipeline;
- the altitude-scenario fuel and warming differences are calculated from the right baseline;
- every flight has exactly one route row.

**Reproducible inputs.** `python -m skytrace.validation.manifest` writes the size and SHA-256 hash of every raw input file (205 files) to `input_manifest.csv`. A rerun can prove it used exactly the same data.

## 3. Scientific validation: what we can and cannot claim

The satellite contrail labels (OpenContrails) cover April 2019 to April 2020. Our flight data (ADSB.lol) starts in February 2023, so the two never overlap. That means the contrail flags and warming numbers are **model estimates** from established physics (the Schmidt–Appleman criterion and the CoCiP model), not checked against observed contrails.

The live mode (OpenSky API plus NOAA GFS forecasts) is coded but untested, because it needs an OpenSky API token. It is a possible extension, not part of the study.

## Known gaps

- Everything has run on one machine (Apple M4, `local[N]`). No cluster run yet.
- Running the stream replay a second time processes nothing, because the checkpoint already marks every file as done. Delete `data/interim/stream/replay/checkpoint/` and `matched/` before rerunning.
- PySpark warns that it does not yet fully support pandas 3. All tests pass with pandas 3, but pinning `pandas<3` would remove the warning.
