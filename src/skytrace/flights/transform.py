"""Spark transforms that turn raw ADS-B positions into the shared `flights` table.

The sampling and segmentation rules follow the codex prototype (`tracks.py` and
`finalize_stream.py`):

1. Keep valid, airborne positions at or above the cruise threshold inside the
   ingest box, on the UTC day of the file they came from.
2. Thin to the earliest position per aircraft per 30-second bin.
3. Clip to the study region.
4. Split each aircraft's positions into flight segments on long gaps or
   physically implausible jumps; `flight_id` is `<icao24>_<segment start epoch s>`.

On top of that, every row gets the shared join columns (`pressure_hpa`,
`level_hpa`, `grid_key`, `date`) computed with native Spark expressions that
reproduce `skytrace.common.grid` exactly (see tests/test_flights_transform.py).
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from functools import reduce

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from skytrace.common.grid import DEFAULT_LEVELS_HPA, GRID_RES_DEG, N_LON

FT_TO_M = 0.3048
KT_TO_MS = 1852.0 / 3600.0
FPM_TO_MS = FT_TO_M / 60.0
EARTH_RADIUS_M = 6_371_008.8
EARTH_RADIUS_KM = EARTH_RADIUS_M / 1000.0

# Column order of the `flights` table (docs/schemas.md).
FLIGHTS_COLUMNS = (
    "flight_id",
    "icao24",
    "callsign",
    "ts",
    "lat",
    "lon",
    "baro_altitude_m",
    "velocity_ms",
    "heading_deg",
    "vertical_rate_ms",
    "pressure_hpa",
    "level_hpa",
    "grid_key",
    "source",
    "date",
)

_UTC_NAMES = {"UTC", "Etc/UTC", "GMT", "Etc/GMT", "Z", "+00:00"}


@dataclass(frozen=True)
class Box:
    """Latitude/longitude box. The eastern edge can be exclusive so adjacent boxes do not overlap."""

    lat_min: float
    lat_max: float
    lon_min: float
    lon_max: float
    include_lon_max: bool = True

    def contains(self, lat: Column, lon: Column) -> Column:
        east = lon <= self.lon_max if self.include_lon_max else lon < self.lon_max
        return lat.between(self.lat_min, self.lat_max) & (lon >= self.lon_min) & east

    def area_km2(self) -> float:
        return (
            EARTH_RADIUS_KM**2
            * math.radians(self.lon_max - self.lon_min)
            * (math.sin(math.radians(self.lat_max)) - math.sin(math.radians(self.lat_min)))
        )

    @staticmethod
    def union(*boxes: Box) -> Box:
        return Box(
            min(b.lat_min for b in boxes),
            max(b.lat_max for b in boxes),
            min(b.lon_min for b in boxes),
            max(b.lon_max for b in boxes),
        )


def boxes_from_config(cfg: Mapping) -> tuple[Box, dict[str, Box], Box]:
    """(study region, candidate subregions + "combined", ingest box) from project.yaml."""
    r = cfg["region"]
    region = Box(r["lat_min"], r["lat_max"], r["lon_min"], r["lon_max"])
    subs = r.get("subregions") or {}
    east_edge = max((s["lon_max"] for s in subs.values()), default=None)
    # Adjacent subregions share an edge; only the outermost keeps it so counts add up.
    subregions = {
        name: Box(r["lat_min"], r["lat_max"], s["lon_min"], s["lon_max"], s["lon_max"] == east_edge)
        for name, s in subs.items()
    }
    if subregions:
        subregions["combined"] = Box.union(*subregions.values())
    ingest = Box.union(region, *subregions.values())
    return region, subregions, ingest


# --------------------------------------------------------------------------- input


def standardize_adsblol(raw: DataFrame, source_date: str) -> DataFrame:
    """Rename and convert ADSB.lol core columns to the `flights` names and SI units.

    Works on the raw daily file and on already-reduced files that only carry
    `icao, timestamp, latitude, longitude, altitude_ft, source` (missing optional
    columns become nulls; a missing `on_ground` is treated as airborne).
    """
    cols = set(raw.columns)

    def optional(name: str, expr: Column, dtype: str) -> Column:
        return (expr if name in cols else F.lit(None)).cast(dtype)

    return raw.select(
        F.lower(F.col("icao")).alias("icao24"),
        F.lit(None).cast("string").alias("callsign"),  # not in the ADSB.lol core files
        F.col("timestamp").cast("timestamp").alias("ts"),
        F.col("latitude").cast("double").alias("lat"),
        F.col("longitude").cast("double").alias("lon"),
        (F.col("altitude_ft").cast("double") * FT_TO_M).alias("baro_altitude_m"),
        optional(
            "ground_speed_kt", F.col("ground_speed_kt").cast("double") * KT_TO_MS, "double"
        ).alias("velocity_ms"),
        optional("track_deg", F.col("track_deg"), "double").alias("heading_deg"),
        optional(
            "vertical_rate_fpm", F.col("vertical_rate_fpm").cast("double") * FPM_TO_MS, "double"
        ).alias("vertical_rate_ms"),
        optional("on_ground", F.col("on_ground"), "boolean").alias("on_ground"),
        optional("source", F.col("source"), "string").alias("source"),
        F.to_date(F.lit(source_date)).alias("source_date"),
    )


# ------------------------------------------------------------------------ cleaning


def cleaning_steps(box: Box, min_altitude_m: float) -> list[tuple[str, Column]]:
    """Ordered row filters. Each later step is counted on rows that passed the earlier ones."""
    return [
        ("valid_icao24", F.col("icao24").rlike("^[0-9a-f]{6}$")),
        (
            "has_position",
            F.col("ts").isNotNull()
            & F.col("lat").isNotNull()
            & F.col("lon").isNotNull()
            & F.col("baro_altitude_m").isNotNull(),
        ),
        ("airborne", ~F.coalesce(F.col("on_ground"), F.lit(False))),
        ("in_ingest_box", box.contains(F.col("lat"), F.col("lon"))),
        ("cruise_altitude", F.col("baro_altitude_m") >= min_altitude_m),
        ("on_file_date", F.to_date("ts") == F.col("source_date")),
    ]


def _all(conditions: Sequence[Column]) -> Column:
    return reduce(lambda a, b: a & b, conditions)


def apply_steps(df: DataFrame, steps: Sequence[tuple[str, Column]]) -> DataFrame:
    return df.filter(_all([cond for _, cond in steps]))


def funnel_counts(df: DataFrame, steps: Sequence[tuple[str, Column]]) -> dict[str, int]:
    """Rows remaining after each cleaning step, computed in a single pass."""
    aggs = [F.count(F.lit(1)).alias("input")]
    for i, (name, _) in enumerate(steps):
        aggs.append(F.count(F.when(_all([c for _, c in steps[: i + 1]]), True)).alias(name))
    row = df.agg(*aggs).first()
    return {k: int(row[k]) for k in row.asDict()}


def sampling_interval_stats(df: DataFrame) -> dict[str, float | None]:
    """Seconds between consecutive distinct positions of the same aircraft (before thinning)."""
    ts = F.col("ts").cast("double")
    w = Window.partitionBy("icao24").orderBy("ts")
    gaps = df.select("icao24", "ts").distinct().select((ts - F.lag(ts).over(w)).alias("dt"))
    gaps = gaps.filter(F.col("dt").between(0.0, 600.0))
    row = gaps.agg(
        F.percentile_approx("dt", [0.1, 0.5, 0.9], 10_000).alias("q"), F.count("dt").alias("n")
    ).first()
    if not row["n"]:
        return {"p10_s": None, "median_s": None, "p90_s": None, "intervals": 0}
    p10, p50, p90 = row["q"]
    return {"p10_s": p10, "median_s": p50, "p90_s": p90, "intervals": int(row["n"])}


def thin(df: DataFrame, seconds: int = 30) -> DataFrame:
    """Keep the earliest position per aircraft per epoch-aligned `seconds` bin.

    Ties on the timestamp are broken by position, altitude and source so reruns
    always keep the same row.
    """
    bin_ = F.floor(F.col("ts").cast("double") / seconds)
    w = Window.partitionBy("icao24", bin_).orderBy("ts", "lat", "lon", "baro_altitude_m", "source")
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


# -------------------------------------------------------------------- segmentation


def segment(
    df: DataFrame,
    max_gap_s: float = 1800.0,
    max_ground_speed_ms: float = 350.0,
    max_vertical_rate_ms: float = 1000.0 / 30.0,
) -> DataFrame:
    """Assign `flight_id`: a new segment starts on the first position of an aircraft,
    after a gap longer than `max_gap_s`, or when the implied ground speed or
    vertical rate from the previous position is implausible.

    Run on all days of a study at once so flights crossing 00:00 UTC keep one ID.
    """
    ts = F.col("ts").cast("double")
    w = Window.partitionBy("icao24").orderBy("ts")
    prev_ts = F.lag(ts).over(w)
    prev_lat = F.lag("lat").over(w)
    prev_lon = F.lag("lon").over(w)
    prev_alt = F.lag("baro_altitude_m").over(w)
    dt = ts - prev_ts
    dlat = F.radians(F.col("lat") - prev_lat)
    dlon = F.radians(F.col("lon") - prev_lon)
    hav = (
        F.sin(dlat / 2) ** 2
        + F.cos(F.radians("lat")) * F.cos(F.radians(prev_lat)) * F.sin(dlon / 2) ** 2
    )
    distance_m = 2 * EARTH_RADIUS_M * F.asin(F.sqrt(F.least(F.lit(1.0), hav)))
    new_segment = (
        dt.isNull()
        | (dt > max_gap_s)
        | (distance_m > max_ground_speed_ms * dt)
        | (F.abs(F.col("baro_altitude_m") - prev_alt) > max_vertical_rate_ms * dt)
    )
    running = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    start = F.last(F.when(new_segment, ts.cast("long")), ignorenulls=True).over(running)
    return df.withColumn("flight_id", F.concat_ws("_", F.col("icao24"), start.cast("string")))


# ------------------------------------------------------------------- grid keys


def _require_utc(df: DataFrame) -> None:
    tz = df.sparkSession.conf.get("spark.sql.session.timeZone")
    if tz not in _UTC_NAMES:
        raise ValueError(
            f"spark.sql.session.timeZone is {tz!r}; grid keys and date partitions need 'UTC'"
        )


def pressure_hpa_col(altitude_m: Column) -> Column:
    """ISA pressure; same formula and operation order as grid.altitude_to_pressure_hpa."""
    troposphere = F.lit(1013.25) * F.pow(F.lit(1.0) - F.lit(2.25577e-5) * altitude_m, 5.25588)
    stratosphere = F.lit(226.32) * F.exp(-(altitude_m - F.lit(11_000.0)) / F.lit(6341.62))
    return F.when(altitude_m <= 11_000.0, troposphere).otherwise(stratosphere)


def nearest_level_col(pressure_hpa: Column, levels: Sequence[int] = DEFAULT_LEVELS_HPA) -> Column:
    """Nearest level in log-pressure; ties go to the earlier level, like min() in grid.py."""
    log_p = F.log(pressure_hpa)
    distances = [F.abs(F.lit(math.log(lv)) - log_p) for lv in levels]
    if len(levels) == 1:
        return F.lit(int(levels[0]))
    best = F.least(*distances)
    expr = F.when(distances[0] == best, F.lit(int(levels[0])))
    for lv, d in zip(levels[1:], distances[1:]):
        expr = expr.when(d == best, F.lit(int(lv)))
    return expr


def lat_index_col(lat: Column) -> Column:
    return F.floor((lat + F.lit(90.0)) / F.lit(GRID_RES_DEG) + F.lit(0.5))


def lon_index_col(lon: Column) -> Column:
    # pmod, not %: Spark's % keeps the sign of the dividend, Python's does not.
    lon = F.pmod(lon + F.lit(180.0), F.lit(360.0)) - F.lit(180.0)
    return F.pmod(F.floor((lon + F.lit(180.0)) / F.lit(GRID_RES_DEG) + F.lit(0.5)), F.lit(N_LON))


def add_grid_keys(df: DataFrame, levels: Sequence[int] = DEFAULT_LEVELS_HPA) -> DataFrame:
    """Add `pressure_hpa`, `level_hpa`, `grid_key` and `date` (all UTC)."""
    _require_utc(df)
    pressure = pressure_hpa_col(F.col("baro_altitude_m"))
    df = df.withColumn("pressure_hpa", pressure)
    df = df.withColumn("level_hpa", nearest_level_col(F.col("pressure_hpa"), levels).cast("int"))
    key = F.concat_ws(
        "_",
        F.date_format("ts", "yyyyMMddHH"),
        F.col("level_hpa").cast("string"),
        lat_index_col(F.col("lat")).cast("string"),
        lon_index_col(F.col("lon")).cast("string"),
    )
    return df.withColumn("grid_key", key).withColumn("date", F.to_date("ts"))


# -------------------------------------------------------------------- reporting


def subregion_summary(df: DataFrame, boxes: Mapping[str, Box]) -> list[dict]:
    """Per UTC day: aircraft, positions and position density in each candidate subregion."""
    aggs = []
    for name, box in boxes.items():
        inside = box.contains(F.col("lat"), F.col("lon"))
        aggs += [
            F.countDistinct(F.when(inside, F.col("icao24"))).alias(f"{name}__aircraft"),
            F.count(F.when(inside, True)).alias(f"{name}__positions"),
        ]
    rows = df.groupBy(F.to_date("ts").alias("date")).agg(*aggs).orderBy("date").collect()
    out = []
    for row in rows:
        for name, box in boxes.items():
            positions = int(row[f"{name}__positions"])
            area = box.area_km2()
            out.append(
                {
                    "date": str(row["date"]),
                    "subregion": name,
                    "aircraft": int(row[f"{name}__aircraft"]),
                    "positions": positions,
                    "area_km2": area,
                    "positions_per_1000_km2": positions * 1000.0 / area,
                }
            )
    return out


# --------------------------------------------------------------------- pipeline


def prepare_positions(
    std: DataFrame, *, ingest_box: Box, min_altitude_m: float, thin_seconds: int = 30
) -> DataFrame:
    """Clean and thin standardized positions inside the ingest box."""
    clean = apply_steps(std, cleaning_steps(ingest_box, min_altitude_m))
    return thin(clean, thin_seconds)


def flights_from_positions(
    positions: DataFrame,
    *,
    region: Box,
    max_gap_s: float = 1800.0,
    max_ground_speed_ms: float = 350.0,
    max_vertical_rate_ms: float = 1000.0 / 30.0,
    levels: Sequence[int] = DEFAULT_LEVELS_HPA,
) -> DataFrame:
    """Clip thinned positions to the study region, segment them and add grid keys."""
    # Clip after thinning so every candidate region shares one sampling rule.
    regional = positions.filter(region.contains(F.col("lat"), F.col("lon")))
    segmented = segment(regional, max_gap_s, max_ground_speed_ms, max_vertical_rate_ms)
    return add_grid_keys(segmented, levels).select(*FLIGHTS_COLUMNS)


def build_flights(
    std: DataFrame,
    *,
    region: Box,
    ingest_box: Box,
    min_altitude_m: float,
    thin_seconds: int = 30,
    max_gap_s: float = 1800.0,
    max_ground_speed_ms: float = 350.0,
    max_vertical_rate_ms: float = 1000.0 / 30.0,
    levels: Sequence[int] = DEFAULT_LEVELS_HPA,
) -> DataFrame:
    """Standardized positions -> `flights` rows (lazy; no Spark action)."""
    positions = prepare_positions(
        std, ingest_box=ingest_box, min_altitude_m=min_altitude_m, thin_seconds=thin_seconds
    )
    return flights_from_positions(
        positions,
        region=region,
        max_gap_s=max_gap_s,
        max_ground_speed_ms=max_ground_speed_ms,
        max_vertical_rate_ms=max_vertical_rate_ms,
        levels=levels,
    )
