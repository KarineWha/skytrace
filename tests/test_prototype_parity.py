"""Optional check: the flights stage reproduces the skytrace-codex prototype exactly.

Runs only when SKYTRACE_PROTOTYPE_DIR points at a prototype folder that holds
`data/tracks-2024-01-*.parquet` and `results/waypoints/`. Those are not in git: copy
them from the original skytrace-codex zip into `prototype/` first. Takes about two minutes:

    SKYTRACE_PROTOTYPE_DIR=prototype pytest tests/test_prototype_parity.py

The prototype's track files are already filtered and thinned, so this checks the
standardize, clean, thin, subregion, clip and segmentation steps against the
prototype's own results with the prototype's own settings. It also checks route
matching against `results/flight_routes`, and, once the BTS month and registry
snapshot are downloaded (`python -m skytrace.flights.routes --config
configs/project.yaml`), that preparing them reproduces `data/bts_week.parquet`.
"""

import glob
import os
from datetime import date
from pathlib import Path

import pytest

PROTO = os.environ.get("SKYTRACE_PROTOTYPE_DIR")
if not PROTO:
    pytest.skip("set SKYTRACE_PROTOTYPE_DIR to run", allow_module_level=True)
pytest.importorskip("pyspark")

import pandas as pd
import pyarrow.dataset as ds
from pyspark.sql import functions as F

from skytrace.flights.routes import (
    BTS_FLIGHT_COLUMNS,
    bts_frame,
    default_inputs,
    link_routes,
    prepare_bts,
    read_bts,
    registrations,
    segment_times,
)
from skytrace.flights.transform import (
    Box,
    flights_from_positions,
    prepare_positions,
    standardize_adsblol,
    subregion_summary,
)

ROOT = Path(PROTO)
REPO = Path(__file__).resolve().parents[1]
DAYS = [f"2024-01-{d}" for d in range(15, 22)]
PROTO_BTS_COLUMNS = {
    "Origin": "origin",
    "Dest": "destination",
    "Reporting_Airline": "airline",
    "Flight_Number_Reporting_Airline": "flight_number",
    "off": "wheels_off",
    "on": "wheels_on",
}
WEST = Box(36.0, 46.0, -100.0, -90.0, include_lon_max=False)
EAST = Box(36.0, 46.0, -90.0, -80.0)
COMBINED = Box.union(WEST, EAST)


def _posix(path) -> str:
    return str(path).replace("\\", "/")


@pytest.fixture(scope="module")
def flights(spark):
    std = None
    for day in DAYS:
        part = standardize_adsblol(
            spark.read.parquet(_posix(ROOT / f"data/tracks-{day}.parquet")), day
        )
        std = part if std is None else std.unionByName(part)
    positions = prepare_positions(std, ingest_box=COMBINED, min_altitude_m=7000, thin_seconds=30)
    positions = positions.cache()
    out = flights_from_positions(positions, region=EAST).cache()
    yield positions, out
    out.unpersist()
    positions.unpersist()


def test_pilot_counts_match(flights):
    positions, _ = flights
    pilot = pd.read_csv(ROOT / "results/pilot.csv").set_index("region")
    names = {
        "west": "Western Midwest",
        "east": "Eastern Midwest / Great Lakes",
        "combined": "Combined",
    }
    boxes = {"west": WEST, "east": EAST, "combined": COMBINED}
    got = {r["subregion"]: r for r in subregion_summary(positions, boxes) if r["date"] == DAYS[0]}
    for key, label in names.items():
        assert got[key]["aircraft"] == pilot.loc[label, "aircraft"]
        assert got[key]["positions"] == pilot.loc[label, "positions"]
        assert got[key]["positions_per_1000_km2"] == pytest.approx(
            pilot.loc[label, "density_per_1000_km2"]
        )


def test_daily_counts_match(flights):
    _, out = flights
    daily = pd.read_csv(ROOT / "results/daily.csv")
    got = (
        out.groupBy("date")
        .agg(F.count(F.lit(1)).alias("positions"), F.countDistinct("icao24").alias("aircraft"))
        .orderBy("date")
        .toPandas()
    )
    assert [str(d) for d in got.date] == daily.day.tolist()
    assert got.positions.tolist() == daily.positions.tolist()
    assert got.aircraft.tolist() == daily.aircraft.tolist()


def test_flight_ids_match_for_every_position(spark, flights):
    _, out = flights
    expected = set(
        ds.dataset(ROOT / "results/flight_screening", format="parquet")
        .to_table(columns=["flight_id"])
        .column("flight_id")
        .to_pylist()
    )
    assert {r[0] for r in out.select("flight_id").distinct().collect()} == expected
    # Explicit files: Spark on Windows cannot list partitioned folders without winutils.
    files = [_posix(p) for p in sorted(glob.glob(str(ROOT / "results/waypoints/day=*/*.parquet")))]
    theirs = spark.read.parquet(*files).select(
        F.lower("icao").alias("icao24"),
        F.col("timestamp").alias("ts"),
        F.col("flight_id").alias("theirs"),
    )
    joined = out.select("icao24", "ts", "flight_id").join(theirs, ["icao24", "ts"], "full_outer")
    row = joined.agg(
        F.count(F.when(F.col("flight_id").isNull(), 1)),
        F.count(F.when(F.col("theirs").isNull(), 1)),
        F.count(F.when(F.col("flight_id") != F.col("theirs"), 1)),
    ).first()
    assert tuple(row) == (0, 0, 0)


def test_routes_match_prototype(spark, flights):
    _, out = flights
    bts = pd.read_parquet(ROOT / "data/bts_week.parquet").rename(columns=PROTO_BTS_COLUMNS)
    routes = link_routes(segment_times(out), bts_frame(spark, bts))
    got = routes.where("candidates = 1").select("flight_id", "origin", "destination").toPandas()
    expected = pd.read_parquet(
        ROOT / "results/flight_routes", columns=["flight_id", "origin", "destination"]
    ).dropna()
    key = lambda d: set(map(tuple, d.to_numpy().tolist()))
    assert len(got) == len(expected)
    assert key(got) == key(expected)


def test_bts_preparation_matches_prototype(flights):
    days = [date.fromisoformat(d) for d in DAYS]
    archives, registry = default_inputs(days, REPO / "data/raw")
    if not all(p.exists() for p in [*archives, registry]):
        pytest.skip(
            "download first: python -m skytrace.flights.routes --config configs/project.yaml"
        )
    _, out = flights
    icao24s = {r[0] for r in out.select("icao24").distinct().collect()}
    raw = pd.concat([read_bts(a) for a in archives], ignore_index=True)
    ours = prepare_bts(
        raw, registrations(icao24s, str(registry)), date(2024, 1, 15), date(2024, 1, 22)
    )
    theirs = pd.read_parquet(ROOT / "data/bts_week.parquet").rename(columns=PROTO_BTS_COLUMNS)
    key = lambda d: set(map(tuple, d[list(BTS_FLIGHT_COLUMNS)].astype(str).to_numpy().tolist()))
    assert key(ours) == key(theirs)


# ---------------------------------------------------------------- weather and contrails
# These need pycontrails, scipy and xarray (installed with `pip install -e ".[science]"`).

PROTO_FLAGS = {
    "pcr_0": "pcr_0",
    "pcr_m4000": "pcr_-4000",
    "pcr_m2000": "pcr_-2000",
    "pcr_p2000": "pcr_2000",
    "pcr_p4000": "pcr_4000",
}


@pytest.fixture(scope="module")
def screened(flights, tmp_path_factory):
    pytest.importorskip("pycontrails")
    pytest.importorskip("xarray")
    from skytrace.modeling.matching import screen_flights
    from skytrace.weather.slabs import build_daily_slabs

    slabs = tmp_path_factory.mktemp("slabs")
    build_daily_slabs(ROOT / "data", slabs, (36.0, 46.0), (-100.0, -80.0))
    _, out = flights
    wp = screen_flights(out, str(slabs), partitions=4).cache()
    yield wp
    wp.unpersist()


def _theirs_waypoints(spark):
    files = [_posix(p) for p in sorted(glob.glob(str(ROOT / "results/waypoints/day=*/*.parquet")))]
    return spark.read.parquet(*files)


def test_screening_flags_match_prototype(spark, screened):
    theirs = _theirs_waypoints(spark).select(
        F.lower("icao").alias("icao24"),
        F.col("timestamp").alias("ts"),
        *[F.col(f"`{t}`").alias(f"t_{ours}") for ours, t in PROTO_FLAGS.items()],
        F.col("temperature_k").alias("t_temperature_k"),
        F.lit(1).alias("t_present"),
    )
    joined = screened.join(theirs, ["icao24", "ts"], "full_outer")
    checks = [
        F.count(F.when(~F.col(c).eqNullSafe(F.col(f"t_{c}")), 1)).alias(c) for c in PROTO_FLAGS
    ]
    checks.append(
        F.count(F.when(F.abs(F.col("temperature_k") - F.col("t_temperature_k")) > 1e-9, 1)).alias(
            "t"
        )
    )
    checks.append(
        F.count(F.when(F.col("flight_id").isNull() | F.col("t_present").isNull(), 1)).alias(
            "missing"
        )
    )
    row = joined.agg(*checks).first().asDict()
    assert row == dict.fromkeys(row, 0)


def test_summaries_match_prototype(screened):
    from skytrace.validation.summaries import conditions, corridors, daily_metrics, flight_screening

    daily = daily_metrics(screened).toPandas()
    expected = pd.read_csv(ROOT / "results/daily.csv")
    cols = ["day", "aircraft", "positions", "valid_waypoints", "favorable_waypoints"]
    assert daily[cols].astype(str).values.tolist() == expected[cols].astype(str).values.tolist()
    assert daily.favorable_pct.tolist() == pytest.approx(expected.favorable_pct.tolist())

    keys = ["day", "hour_utc", "altitude_band_ft"]
    got = conditions(screened).toPandas().sort_values(keys, ignore_index=True)
    exp = (
        pd.read_parquet(ROOT / "results/conditions")
        .astype({"day": str})
        .sort_values(keys, ignore_index=True)
    )
    # Hours with no weather (after the last ERA5 time) have no favorable count.
    for c in ["hour_utc", "altitude_band_ft", "positions", "valid", "favorable"]:
        assert (
            got[c].fillna(-1).astype("int64").tolist() == exp[c].fillna(-1).astype("int64").tolist()
        ), c
    assert got.mean_ice_relative_humidity.tolist() == pytest.approx(
        exp.mean_ice_relative_humidity.tolist(), nan_ok=True
    )

    screening = flight_screening(screened)
    got = screening.toPandas().sort_values("flight_id", ignore_index=True)
    exp = pd.read_parquet(ROOT / "results/flight_screening").sort_values(
        "flight_id", ignore_index=True
    )
    for c in ["flight_id", "positions", "entry_cell", "exit_cell"]:
        assert got[c].tolist() == exp[c].tolist(), c
    for c in ["pcr_seconds", "valid_seconds"]:
        assert got[c].tolist() == pytest.approx(exp[c].tolist()), c

    keys = ["entry_cell", "exit_cell"]
    got = corridors(screening).toPandas().sort_values(keys, ignore_index=True)
    exp = pd.read_parquet(ROOT / "results/corridors").sort_values(keys, ignore_index=True)
    assert got[[*keys, "segments"]].values.tolist() == exp[[*keys, "segments"]].values.tolist()
    assert got.pcr_seconds.tolist() == pytest.approx(exp.pcr_seconds.tolist())


def test_route_exposure_matches_prototype(spark, flights, screened):
    from skytrace.validation.summaries import flight_screening, route_exposure

    _, out = flights
    bts = pd.read_parquet(ROOT / "data/bts_week.parquet").rename(columns=PROTO_BTS_COLUMNS)
    routes = link_routes(segment_times(out), bts_frame(spark, bts))
    keys = ["origin", "destination"]
    got = (
        route_exposure(routes, flight_screening(screened))
        .toPandas()
        .sort_values(keys, ignore_index=True)
    )
    exp = pd.read_csv(ROOT / "results/airport_pairs.csv").sort_values(keys, ignore_index=True)
    assert got[[*keys, "segments"]].values.tolist() == exp[[*keys, "segments"]].values.tolist()
    assert got.pcr_seconds.tolist() == pytest.approx(exp.pcr_seconds.tolist())
    assert got.valid_seconds.tolist() == pytest.approx(exp.valid_seconds.tolist())


def _request():
    from skytrace.weather.era5 import Era5Request

    cfg = {
        "weather": {
            "met_levels_hpa": [150, 175, 200, 225, 250, 300, 350, 400, 450],
            "met_every_hours": 6,
            "domain": {},
            "store": "",
        }
    }
    return Era5Request.from_config(cfg, [date.fromisoformat(d) for d in DAYS])


def test_region_pilot_matches_prototype(flights):
    pytest.importorskip("pycontrails")
    from skytrace.flights.transform import FT_TO_M
    from skytrace.validation.pilot import compare_regions
    from skytrace.weather.era5 import expected_files, load_cube

    positions, _ = flights
    day = date(2024, 1, 15)
    pos = (
        positions.where(F.to_date("ts") == F.lit(str(day)))
        .select(
            "icao24",
            "ts",
            "lat",
            "lon",
            "source",
            F.round(F.col("baro_altitude_m") / F.lit(FT_TO_M)).cast("int").alias("altitude_ft"),
        )
        .toPandas()
    )
    r = _request()
    met = load_cube(ROOT / "data", expected_files(r, "met", day))
    rad = load_cube(ROOT / "data", expected_files(r, "rad", day))
    got = compare_regions(pos, met, rad, {"west": WEST, "east": EAST, "combined": COMBINED}, day)
    names = {
        "Western Midwest": "west",
        "Eastern Midwest / Great Lakes": "east",
        "Combined": "combined",
    }
    exp = pd.read_csv(ROOT / "results/pilot.csv")
    exp["region"] = exp.region.map(names)
    got, exp = got.set_index("region"), exp.set_index("region")
    assert got.index.tolist() == exp.index.tolist()  # same ranking
    for c in ["aircraft", "positions", "valid_cells", "persistent_cells", "opencontrails_scenes"]:
        assert got[c].tolist() == exp[c].tolist(), c
    assert got.density_per_1000_km2.tolist() == pytest.approx(exp.density_per_1000_km2.tolist())
    # Storage depends on Parquet encoding details, so only roughly equal.
    assert got.estimated_week_MiB.tolist() == pytest.approx(
        exp.estimated_week_MiB.tolist(), rel=0.05
    )


def test_model_selection_and_one_baseline_match_prototype(screened):
    pytest.importorskip("pycontrails")
    from skytrace.modeling.cocip import atmosphere, eligible_window, evaluate, select_sections
    from skytrace.validation.summaries import flight_screening
    from skytrace.weather.era5 import expected_files, load_cube

    r = _request()
    met = load_cube(ROOT / "data", expected_files(r, "met"))
    rad = load_cube(ROOT / "data", expected_files(r, "rad"))
    screening = flight_screening(screened).toPandas()
    ids = screening.loc[screening.pcr_seconds >= 60, "flight_id"].tolist()
    wp = (
        screened.where(F.col("flight_id").isin(ids))
        .select("flight_id", "ts", "lon", "lat", "altitude_ft", "pcr_0")
        .toPandas()
    )
    sections = select_sections(screening, wp, window=eligible_window(rad.time.values, 12), limit=28)
    exp = pd.read_csv(ROOT / "results/altitude_scenarios.csv")
    assert [fid for fid, _ in sections] == exp[exp.shift_ft == 0].flight_id.tolist()

    fid, data = sections[0]
    m, rd = atmosphere(met, rad, data.ts.min(), data.ts.max(), 12)
    types = (
        pd.read_csv(ROOT / "data/aircraft_types.csv", dtype=str)
        .set_index("icao24")
        .typecode.to_dict()
    )
    row = evaluate(data, 0, m, rd, fid, types.get(fid.split("_")[0], ""))
    base = exp[(exp.flight_id == fid) & (exp.shift_ft == 0)].iloc[0]
    assert row["fuel_kg"] == pytest.approx(base.fuel_kg, rel=1e-3)
    assert row["energy_forcing_J"] == pytest.approx(base.energy_forcing_J, rel=0.02, abs=1e9)
