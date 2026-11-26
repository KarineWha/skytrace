"""Summary tables over the screened `waypoints` (daily, hourly, per flight, per corridor).

These are what the dashboard and report read:

- `daily_metrics`: positions, aircraft, positions with weather and PCR positions per day
- `conditions`: the same by UTC hour and 2,000 ft altitude band, with mean temperature and RHi
- `flight_screening`: per flight segment, time in PCR air and time with weather; a gap
  longer than two minutes between positions earns no time
- `corridors`: segments and PCR time by entry and exit 1° cell of the region
- `route_exposure`: segments and PCR time by origin-destination airport pair
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

MAX_CREDIT_GAP_S = 120.0


def _day(col: str = "ts"):
    return F.date_format(col, "yyyy-MM-dd")


def daily_metrics(waypoints: DataFrame) -> DataFrame:
    return (
        waypoints.groupBy(_day().alias("day"))
        .agg(
            F.countDistinct("icao24").alias("aircraft"),
            F.count(F.lit(1)).alias("positions"),
            F.count("pcr_0").alias("valid_waypoints"),
            F.sum("pcr_0").cast("long").alias("favorable_waypoints"),
        )
        .withColumn("favorable_pct", 100 * F.col("favorable_waypoints") / F.col("valid_waypoints"))
        .orderBy("day")
    )


def conditions(waypoints: DataFrame) -> DataFrame:
    band = (F.floor(F.col("altitude_ft") / 2000) * 2000).alias("altitude_band_ft")
    return waypoints.groupBy(_day().alias("day"), F.hour("ts").alias("hour_utc"), band).agg(
        F.count(F.lit(1)).alias("positions"),
        F.count("pcr_0").alias("valid"),
        F.sum("pcr_0").cast("long").alias("favorable"),
        F.avg("temperature_k").alias("mean_temperature_k"),
        F.avg("rhi").alias("mean_ice_relative_humidity"),
    )


def flight_screening(waypoints: DataFrame) -> DataFrame:
    ts = F.col("ts").cast("double")
    order = Window.partitionBy("flight_id").orderBy("ts")
    delta = F.lead(ts).over(order) - ts
    seconds = F.when(delta.between(0, MAX_CREDIT_GAP_S), delta).otherwise(F.lit(0.0))
    cell = F.concat_ws(",", F.floor("lat"), F.floor("lon"))
    seg = waypoints.withColumn("seconds", seconds).withColumn("cell", cell)
    return seg.groupBy("flight_id").agg(
        F.count(F.lit(1)).alias("positions"),
        F.min("ts").alias("first_utc"),
        F.max("ts").alias("last_utc"),
        F.min_by("cell", "ts").alias("entry_cell"),
        F.max_by("cell", "ts").alias("exit_cell"),
        F.sum(F.when(F.col("pcr_0") == 1, F.col("seconds")).otherwise(0.0)).alias("pcr_seconds"),
        F.sum(F.when(F.col("pcr_0").isNotNull(), F.col("seconds")).otherwise(0.0)).alias(
            "valid_seconds"
        ),
    )


def corridors(screening: DataFrame) -> DataFrame:
    return screening.groupBy("entry_cell", "exit_cell").agg(
        F.count(F.lit(1)).alias("segments"),
        F.sum("pcr_seconds").alias("pcr_seconds"),
        F.sum("valid_seconds").alias("valid_seconds"),
    )


def write_all(waypoints: DataFrame, out: str) -> dict:
    """Write every summary table under `out` (a folder or URI) from `waypoints`.

    Returns the small results as pandas: `daily` always, `route_exposure` when
    `<out>/flight_routes` exists. Writing the CSV copies is left to the caller.
    """
    spark = waypoints.sparkSession
    daily_metrics(waypoints).write.mode("overwrite").parquet(f"{out}/daily_metrics")
    conditions(waypoints).write.mode("overwrite").parquet(f"{out}/conditions")
    flight_screening(waypoints).write.mode("overwrite").parquet(f"{out}/flight_screening")
    screening = spark.read.parquet(f"{out}/flight_screening")
    corridors(screening).write.mode("overwrite").parquet(f"{out}/corridors")
    result = {"daily": spark.read.parquet(f"{out}/daily_metrics").orderBy("day").toPandas()}
    try:
        routes = spark.read.parquet(f"{out}/flight_routes")
    except Exception:  # noqa: BLE001 - routes are optional (need the BTS inputs)
        routes = None
    if routes is not None:
        result["route_exposure"] = route_exposure(routes, screening).toPandas()
    return result


def route_exposure(flight_routes: DataFrame, screening: DataFrame) -> DataFrame:
    """PCR time per matched airport pair (segments with a unique BTS match only)."""
    matched = flight_routes.where(F.col("candidates") == 1).select(
        "flight_id", "origin", "destination"
    )
    return (
        screening.join(matched, "flight_id")
        .groupBy("origin", "destination")
        .agg(
            F.count(F.lit(1)).alias("segments"),
            F.sum("pcr_seconds").alias("pcr_seconds"),
            F.sum("valid_seconds").alias("valid_seconds"),
        )
        .orderBy(F.desc("pcr_seconds"), "origin", "destination")
    )
