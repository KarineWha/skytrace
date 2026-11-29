"""CoCiP and Poll-Schumann on Spark workers (Person 3, scaled out by Person 4).

Candidate flights are grouped by (UTC day of first position, hash bucket) and handed to
`applyInPandas`. Each group:

1. loads its day's ERA5 window once per Python worker (cached across groups),
2. picks each flight's most exposed steady cruise section (`cocip.pick_sections`),
3. runs Poll-Schumann per section and altitude shift,
4. runs CoCiP once per flight (`batch_size=1`, the default) or on batches of flights,
5. returns one row per 1-minute waypoint with fuel and energy forcing.

The physics and settings are those of `skytrace.modeling.cocip.evaluate`; only the
scheduling differs. With `batch_size=1` each flight's result is identical to `evaluate`
(checked on the January 2024 week: 1,130 flights, EF within 1e-7 relative, fuel exact).

Batching is about 30% faster but not reproducible per flight, for two reasons found on
the same week. (1) CoCiP crops the weather around all flights in the call (default
±10°), so a contrail's lifetime depends on its batch-mates; `met_buffer_deg` covering
the whole padded domain removes this, and batching then requires it. (2) CoCiP's
30-minute integration steps start at the batch's earliest waypoint, which still moves
single flights by up to ~800 GJ, although the week's total agrees within 0.2%. `cocip_flight` sums the waypoint rows per flight and shift.

ERA5 is read from `era5_root`: a local folder, or `sparkfiles://<name>` for a folder
shipped with `spark-submit --archives era5.zip#<name>`.
"""

from __future__ import annotations

import functools
import time
from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from skytrace.modeling.cocip import (
    KG_CO2_PER_KG_FUEL,
    atmosphere,
    contrail_model,
    performance_track,
    pick_sections,
    segment_fuel_kg,
)

INPUT_COLUMNS = ["flight_id", "ts", "lon", "lat", "altitude_ft", "pcr_0"]
# A group's sections start on its day and may run past midnight by up to this much.
MAX_SPILL = timedelta(hours=12)

WAYPOINT_SCHEMA = T.StructType(
    [
        T.StructField("flight_id", T.StringType()),
        T.StructField("shift_ft", T.IntegerType()),
        T.StructField("time", T.TimestampType()),
        T.StructField("longitude", T.DoubleType()),
        T.StructField("latitude", T.DoubleType()),
        T.StructField("altitude_ft", T.DoubleType()),
        T.StructField("fuel_kg", T.DoubleType()),
        T.StructField("ef_j", T.DoubleType()),
        T.StructField("contrail_age_h", T.DoubleType()),
        T.StructField("source_type", T.StringType()),
        T.StructField("modeled_type", T.StringType()),
        T.StructField("type_imputed", T.BooleanType()),
        T.StructField("cocip_seconds", T.DoubleType()),
        T.StructField("error", T.StringType()),
    ]
)


def _stamp(name: str) -> datetime:
    return datetime.strptime(name.split("-")[1].removesuffix(".nc"), "%Y%m%d%H")


def _local_root(root: str) -> Path:
    if root.startswith("sparkfiles://"):
        from pyspark import SparkFiles

        return Path(SparkFiles.get(root.removeprefix("sparkfiles://")))
    return Path(root)


def era5_window(root: str) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Valid-time range of the radiation files (rad files are valid 30 min before the stamp)."""
    stamps = sorted(_stamp(p.name) for p in _local_root(root).glob("rad-*.nc"))
    if not stamps:
        raise FileNotFoundError(f"no rad-*.nc files in {root}")
    return (
        pd.Timestamp(stamps[0] - timedelta(minutes=30), tz="UTC"),
        pd.Timestamp(stamps[-1] - timedelta(minutes=30), tz="UTC"),
    )


@functools.lru_cache(maxsize=2)
def day_atmosphere(root: str, day: str, max_age_hours: float):
    """(met, rad) MetDatasets for sections starting on `day` (YYYY-MM-DD), cached per worker."""
    from skytrace.weather.era5 import load_cube

    directory = _local_root(root)
    start = datetime.fromisoformat(day)
    end = start + timedelta(days=1) + MAX_SPILL
    lo = start - timedelta(hours=12)
    hi = end + timedelta(hours=max_age_hours + 12)

    def names(kind: str) -> list[str]:
        files = sorted(p.name for p in directory.glob(f"{kind}-*.nc"))
        return [n for n in files if lo <= _stamp(n) <= hi]

    met = load_cube(directory, names("met"))
    rad = load_cube(directory, names("rad"))
    return atmosphere(met, rad, pd.Timestamp(start), pd.Timestamp(end), max_age_hours)


def _rows(flight, info: dict, seconds: float, error: str | None = None) -> pd.DataFrame:
    if flight is None:
        return pd.DataFrame([{**info, "cocip_seconds": seconds, "error": error}])
    ef = np.asarray(flight["ef"], dtype=float).copy()
    ef[-1] = np.nan  # the last waypoint starts no segment
    age = flight.get("contrail_age")
    age_h = (
        np.asarray(age, dtype="timedelta64[s]").astype(float) / 3600
        if age is not None
        else np.full(len(ef), np.nan)
    )
    return pd.DataFrame(
        {
            **info,
            "time": pd.to_datetime(flight["time"]),
            "longitude": flight["longitude"],
            "latitude": flight["latitude"],
            "altitude_ft": flight.altitude_ft,
            "fuel_kg": segment_fuel_kg(flight),
            "ef_j": ef,
            "contrail_age_h": age_h,
            "cocip_seconds": seconds,
            "error": error,
        }
    )


def make_group_fn(
    era5_root: str,
    *,
    shifts: Sequence[int] = (0,),
    band_ft: tuple[float, float] = (28000, 41000),
    min_exposure_s: float = 60.0,
    max_age_hours: float = 12,
    batch_size: int = 1,
    met_buffer_deg: float | None = None,
):
    """The `applyInPandas` function. `batch_size` = flights per CoCiP call (0 = whole group)."""
    if batch_size != 1 and met_buffer_deg is None:
        raise ValueError("batching needs met_buffer_deg covering the ERA5 domain, e.g. 60")
    shifts = tuple(int(s) for s in shifts)

    def run(pdf: pd.DataFrame) -> pd.DataFrame:
        if pdf.empty:
            return pd.DataFrame(columns=WAYPOINT_SCHEMA.names)
        met, rad = day_atmosphere(era5_root, str(pdf["day"].iloc[0]), max_age_hours)
        types = pdf.groupby("flight_id").typecode.first().fillna("").to_dict()
        pdf = pdf.assign(ts=pd.to_datetime(pdf.ts, utc=True))
        sections = pick_sections(
            pdf[INPUT_COLUMNS], limit=0, band_ft=band_ft, min_exposure_s=min_exposure_s
        )
        tracks, out = [], []
        for fid, frame in sections:
            for shift in shifts:
                info = {"flight_id": fid, "shift_ft": shift, "source_type": types.get(fid, "")}
                try:
                    prepared = performance_track(
                        frame, shift, met, fid, info["source_type"], band_ft=band_ft
                    )
                except Exception as exc:  # noqa: BLE001 - recorded per flight
                    out.append(_rows(None, info, 0.0, f"fuel: {exc!r}"[:500]))
                    continue
                if prepared is not None:  # None: shifted outside the cruise band
                    tracks.append(prepared)
        model = contrail_model(met, rad, max_age_hours, met_buffer_deg)
        size = batch_size or max(len(tracks), 1)
        for i in range(0, len(tracks), size):
            chunk = tracks[i : i + size]
            started = time.perf_counter()
            try:
                results = model.eval([flight for flight, _ in chunk])
                results = results if isinstance(results, list) else [results]
                per = (time.perf_counter() - started) / len(chunk)
                out += [_rows(r, info, per) for r, (_, info) in zip(results, chunk, strict=True)]
            except Exception:  # noqa: BLE001 - retry one by one so one bad flight is isolated
                for flight, info in chunk:
                    t0 = time.perf_counter()
                    try:
                        result = model.eval(flight)
                        out.append(_rows(result, info, time.perf_counter() - t0))
                    except Exception as exc:  # noqa: BLE001
                        out.append(
                            _rows(None, info, time.perf_counter() - t0, f"cocip: {exc!r}"[:500])
                        )
        if not out:
            return conform(pd.DataFrame(columns=WAYPOINT_SCHEMA.names))
        return conform(pd.concat(out, ignore_index=True))

    return run


def conform(frame: pd.DataFrame) -> pd.DataFrame:
    """Columns in schema order with dtypes Arrow can cast, also for error-only groups."""
    frame = frame.reindex(columns=WAYPOINT_SCHEMA.names)
    for field in WAYPOINT_SCHEMA.fields:
        col = frame[field.name]
        if isinstance(field.dataType, T.TimestampType):
            col = pd.to_datetime(col)
            frame[field.name] = col.dt.tz_localize(None) if col.dt.tz is not None else col
        elif isinstance(field.dataType, (T.StringType, T.BooleanType)):
            frame[field.name] = col.astype(object).where(col.notna(), None)
        elif isinstance(field.dataType, T.IntegerType):
            frame[field.name] = col.astype("int32")
        else:
            frame[field.name] = col.astype("float64")
    return frame


def cocip_waypoints(
    positions: DataFrame,
    era5_root: str,
    *,
    buckets: int,
    shifts: Sequence[int] = (0,),
    band_ft: tuple[float, float] = (28000, 41000),
    min_exposure_s: float = 60.0,
    max_age_hours: float = 12,
    batch_size: int = 1,
    met_buffer_deg: float | None = None,
) -> DataFrame:
    """Per-waypoint CoCiP output for every flight in `positions`.

    `positions` needs INPUT_COLUMNS plus `day` (YYYY-MM-DD of the flight's first
    position) and `typecode` (may be null).
    """
    fn = make_group_fn(
        era5_root,
        shifts=shifts,
        band_ft=band_ft,
        min_exposure_s=min_exposure_s,
        max_age_hours=max_age_hours,
        batch_size=batch_size,
        met_buffer_deg=met_buffer_deg,
    )
    return (
        positions.withColumn("bucket", F.abs(F.hash("flight_id")) % buckets)
        .groupBy("day", "bucket")
        .applyInPandas(fn, schema=WAYPOINT_SCHEMA)
    )


def cocip_flights(waypoints: DataFrame) -> DataFrame:
    """One row per flight and shift: the same totals as `cocip.summarize`."""
    ok = F.col("error").isNull()
    return waypoints.groupBy("flight_id", "shift_ft").agg(
        F.first("source_type", ignorenulls=True).alias("source_type"),
        F.first("modeled_type", ignorenulls=True).alias("modeled_type"),
        F.first("type_imputed", ignorenulls=True).alias("type_imputed"),
        F.when(F.count(F.when(ok, 1)) > 0, F.count(F.when(ok, 1)) - 1).alias("minutes"),
        F.sum("ef_j").alias("energy_forcing_J"),
        F.sum("fuel_kg").alias("fuel_kg"),
        (F.sum("fuel_kg") * KG_CO2_PER_KG_FUEL).alias("co2_kg"),
        F.count("ef_j").alias("ef_valid_segments"),
        F.max("contrail_age_h").alias("max_contrail_age_h"),
        F.min("time").alias("first_utc"),
        F.max("time").alias("last_utc"),
        F.first("cocip_seconds", ignorenulls=True).alias("cocip_seconds"),
        F.first("error", ignorenulls=True).alias("error"),
    )
