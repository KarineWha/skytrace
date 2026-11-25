"""Airline, flight number and airports for flight segments, from BTS on-time records.

ADSB.lol has no callsign or flight number, so a segment only says which aircraft
flew where. The Bureau of Transportation Statistics (BTS) publishes every domestic
flight of the reporting US airlines with its tail number, airline, flight number,
airports and times. The OpenSky aircraft database links a tail number to the
aircraft's icao24 address. A segment gets a route when exactly one BTS flight of
the same aircraft was in the air for the whole time the segment was observed.
International, cargo and private flights are not in BTS and stay unmatched.

Ported from the prototype's `routes.py`; `jobs/build_routes.py` runs it.

Download the BTS months and registry snapshot for the study days:
    python -m skytrace.flights.routes --config configs/project.yaml
"""

from __future__ import annotations

import argparse
import zipfile
from collections.abc import Iterable, Sequence
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from skytrace.flights.aircraft import REGISTRY_URL, read_registry

BTS_URL = (
    "https://transtats.bts.gov/PREZIP/"
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
)
BTS_COLUMNS = [
    "FlightDate",
    "CRSDepTime",
    "Tail_Number",
    "Reporting_Airline",
    "Flight_Number_Reporting_Airline",
    "Origin",
    "Dest",
    "DepDelay",
    "ActualElapsedTime",
    "TaxiOut",
    "TaxiIn",
    "Cancelled",
    "Diverted",
]
# One row per BTS flight that can be matched (output of prepare_bts).
BTS_FLIGHT_COLUMNS = (
    "icao24",
    "origin",
    "destination",
    "airline",
    "flight_number",
    "wheels_off",
    "wheels_on",
)
ROUTE_FIELDS = ("origin", "destination", "airline", "flight_number", "wheels_off", "wheels_on")
# The flight_routes table: one row per flight_id in `flights`.
ROUTE_COLUMNS = ("flight_id", "icao24", "first_ts", "last_ts", *ROUTE_FIELDS, "candidates")


def bts_url(year: int, month: int) -> str:
    return BTS_URL.format(year=year, month=month)


def bts_months(start: date, end: date) -> list[tuple[int, int]]:
    """(year, month) of every BTS file needed for flights airborne in [start, end).

    Starts a day early: an evening departure, local time, on the day before the
    study window can still be in the air after 00:00 UTC.
    """
    months, day = [], start - timedelta(days=1)
    while day < end:
        if (day.year, day.month) not in months:
            months.append((day.year, day.month))
        day += timedelta(days=1)
    return months


def download(url: str, path: Path, timeout: float = 300.0) -> Path:
    """Fetch `url` to `path` unless it exists, via a `.part` file so a cut-off download never looks complete."""
    import requests

    if path.exists():
        return path
    path.parent.mkdir(parents=True, exist_ok=True)
    part = path.with_name(path.name + ".part")
    with requests.get(url, stream=True, timeout=timeout) as r:
        r.raise_for_status()
        with part.open("wb") as f:
            for chunk in r.iter_content(1024**2):
                f.write(chunk)
    if path.suffix == ".zip":
        with zipfile.ZipFile(part) as z:
            if z.testzip() is not None:
                raise OSError(f"corrupt download: {url}")
    part.replace(path)
    return path


def registrations(icao24s: set[str], registry: str) -> pd.DataFrame:
    """icao24 -> tail number, keeping only pairs that are unique in both directions."""
    reg = read_registry(icao24s, registry, ["icao24", "registration"]).dropna()
    reg["registration"] = reg.registration.str.strip().str.upper()
    reg = reg.drop_duplicates()
    unique = ~reg.duplicated("registration", keep=False) & ~reg.duplicated("icao24", keep=False)
    return reg[unique].reset_index(drop=True)


def read_bts(archive: str | Path) -> pd.DataFrame:
    """The columns route matching needs from one monthly BTS zip."""
    with zipfile.ZipFile(archive) as z:
        name = next(n for n in z.namelist() if n.lower().endswith(".csv"))
        with z.open(name) as f:
            return pd.read_csv(f, usecols=BTS_COLUMNS, low_memory=False)


def prepare_bts(bts: pd.DataFrame, regs: pd.DataFrame, start: date, end: date) -> pd.DataFrame:
    """Completed BTS flights by a known aircraft that were airborne in [start, end) UTC.

    BTS gives the scheduled departure in local time at the origin, the departure
    delay, taxi-out, gate-to-gate time and taxi-in, all in minutes, so
        wheels_off = scheduled departure (to UTC) + delay + taxi-out
        wheels_on  = scheduled departure (to UTC) + delay + gate-to-gate - taxi-in
    Origins without a known time zone are dropped, as are departures in the
    repeated or skipped hour of a daylight-saving change.
    """
    import airportsdata

    df = bts.dropna()
    df = df[(df.Cancelled == 0) & (df.Diverted == 0)].copy()
    df["registration"] = df.Tail_Number.astype("string").str.strip().str.upper()
    df = df.merge(regs, on="registration")
    zones = airportsdata.load("IATA")
    df["zone"] = df.Origin.map(lambda code: zones.get(code, {}).get("tz"))
    df = df.dropna(subset=["zone"])
    if df.empty:
        return pd.DataFrame(columns=list(BTS_FLIGHT_COLUMNS))
    hhmm = df.CRSDepTime.astype("int64")
    local = pd.to_datetime(df.FlightDate) + pd.to_timedelta(
        (hhmm // 100) * 60 + hhmm % 100, unit="m"
    )
    departure = pd.concat(
        [
            local.loc[idx]
            .dt.tz_localize(zone, ambiguous="NaT", nonexistent="NaT")
            .dt.tz_convert("UTC")
            for zone, idx in df.groupby("zone").groups.items()
        ]
    ).reindex(df.index)
    minutes = lambda col: pd.to_timedelta(df[col], unit="m")
    df["wheels_off"] = departure + minutes("DepDelay") + minutes("TaxiOut")
    df["wheels_on"] = (
        departure + minutes("DepDelay") + minutes("ActualElapsedTime") - minutes("TaxiIn")
    )
    lo, hi = pd.Timestamp(start, tz="UTC"), pd.Timestamp(end, tz="UTC")
    df = df[(df.wheels_off < hi) & (df.wheels_on >= lo) & (df.wheels_on > df.wheels_off)]
    out = pd.DataFrame(
        {
            "icao24": df.icao24.astype(str),
            "origin": df.Origin.astype(str),
            "destination": df.Dest.astype(str),
            "airline": df.Reporting_Airline.astype(str),
            "flight_number": df.Flight_Number_Reporting_Airline.astype("int64"),
            "wheels_off": df.wheels_off.dt.as_unit("us"),
            "wheels_on": df.wheels_on.dt.as_unit("us"),
        }
    )
    return out.drop_duplicates().sort_values(["icao24", "wheels_off"]).reset_index(drop=True)


def bts_frame(spark: SparkSession, bts: pd.DataFrame) -> DataFrame:
    """Spark copy of `prepare_bts` output.

    Times travel as epoch seconds: converting pandas or Python datetimes would use
    the machine's local time zone rather than UTC.
    """
    epoch = pd.Timestamp(0, tz="UTC")
    seconds = lambda col: ((bts[col] - epoch) // pd.Timedelta(seconds=1)).astype("int64")
    rows = (
        bts.assign(wheels_off=seconds("wheels_off"), wheels_on=seconds("wheels_on"))[
            list(BTS_FLIGHT_COLUMNS)
        ]
        .astype(object)
        .to_numpy()
        .tolist()
    )
    schema = T.StructType(
        [T.StructField(c, T.StringType()) for c in BTS_FLIGHT_COLUMNS[:4]]
        + [T.StructField(c, T.LongType()) for c in BTS_FLIGHT_COLUMNS[4:]]
    )
    return (
        spark.createDataFrame(rows, schema)
        .withColumn("wheels_off", F.timestamp_seconds("wheels_off"))
        .withColumn("wheels_on", F.timestamp_seconds("wheels_on"))
    )


def segment_times(flights: DataFrame) -> DataFrame:
    """First and last observed position of every flight segment."""
    return flights.groupBy("flight_id", "icao24").agg(
        F.min("ts").alias("first_ts"), F.max("ts").alias("last_ts")
    )


def link_routes(segments: DataFrame, bts: DataFrame) -> DataFrame:
    """One row per segment. `candidates` counts the BTS flights airborne for the whole
    segment; route fields are filled only when it is exactly 1."""
    b = bts.withColumnRenamed("icao24", "bts_icao24")
    covers = (
        (F.col("icao24") == F.col("bts_icao24"))
        & (F.col("first_ts") >= F.col("wheels_off"))
        & (F.col("last_ts") <= F.col("wheels_on"))
    )
    found = (
        segments.join(b, covers)
        .groupBy("flight_id")
        .agg(
            F.count(F.lit(1)).alias("candidates"),
            *[F.first(c).alias(c) for c in ROUTE_FIELDS],
        )
    )
    out = segments.join(found, "flight_id", "left").withColumn(
        "candidates", F.coalesce("candidates", F.lit(0))
    )
    for c in ROUTE_FIELDS:
        out = out.withColumn(c, F.when(F.col("candidates") == 1, F.col(c)))
    return out.select(*ROUTE_COLUMNS)


def match_summary(routes: DataFrame) -> dict[str, int]:
    row = routes.agg(
        F.count(F.lit(1)).alias("segments"),
        F.count(F.when(F.col("candidates") == 1, 1)).alias("matched"),
        F.count(F.when(F.col("candidates") > 1, 1)).alias("ambiguous"),
        F.count(F.when(F.col("candidates") == 0, 1)).alias("not_in_bts"),
    ).first()
    return {k: int(v) for k, v in row.asDict().items()}


def airport_pairs(routes: DataFrame) -> DataFrame:
    """Matched segments per origin-destination pair, busiest first."""
    return (
        routes.where(F.col("candidates") == 1)
        .groupBy("origin", "destination")
        .agg(F.count(F.lit(1)).alias("segments"), F.countDistinct("icao24").alias("aircraft"))
        .orderBy(F.desc("segments"), "origin", "destination")
    )


def default_inputs(
    days: Sequence[date], raw_dir: Path, registry_month: str | None = None
) -> tuple[list[Path], Path]:
    """Where the downloader puts the BTS zips and registry snapshot for these days."""
    start, end = min(days), max(days) + timedelta(days=1)
    archives = [
        raw_dir / "bts" / bts_url(y, m).rsplit("/", 1)[-1] for y, m in bts_months(start, end)
    ]
    month = registry_month or start.strftime("%Y-%m")
    return archives, raw_dir / "opensky" / f"aircraftDatabase-{month}.csv"


def _days_from(config: Path | None, days: Iterable[date]) -> list[date]:
    days = list(days)
    if config:
        import yaml

        cfg = yaml.safe_load(config.read_text())
        days += [date.fromisoformat(str(d)) for d in cfg["time"]["sampled_days"]]
    return sorted(set(days))


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--days", nargs="*", type=date.fromisoformat, default=[])
    p.add_argument("--config", type=Path, help="use time.sampled_days from this YAML file")
    p.add_argument(
        "--raw", type=Path, default=Path("data/raw"), help="writes bts/ and opensky/ here"
    )
    p.add_argument("--registry-month", help="YYYY-MM; default: month of the first day")
    a = p.parse_args(argv)
    days = _days_from(a.config, a.days)
    if not days:
        p.error("give --days or --config")
    archives, registry = default_inputs(days, a.raw, a.registry_month)
    start, end = min(days), max(days) + timedelta(days=1)
    for (year, month), path in zip(bts_months(start, end), archives, strict=True):
        print(download(bts_url(year, month), path), flush=True)
    month = registry.stem.removeprefix("aircraftDatabase-")
    print(download(REGISTRY_URL.format(month=month), registry), flush=True)


if __name__ == "__main__":
    main()
