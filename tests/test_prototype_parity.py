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
