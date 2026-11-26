"""Match positions to the weather and screen them for persistent contrails, in Spark.

The weather is interpolated on the executors (`mapInPandas`), one day's slab at a
time, so no weather table is joined and nothing large is shuffled. The same function
serves the batch job (`jobs/match_weather.py`, on the `flights` table) and the
streaming job (`jobs/stream_match.py`, on files that follow the streaming contract).
"""

from __future__ import annotations

from collections.abc import Sequence
from functools import partial

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from skytrace.flights.transform import FT_TO_M, Box
from skytrace.modeling.screening import (
    CONTRACT_COLUMNS,
    FLIGHTS_COLUMNS,
    PositionColumns,
    classify,
    flag_column,
)

# Streaming contract: what a producer publishes into the inbox.
CONTRACT_SCHEMA = (
    "icao string, timestamp timestamp, latitude double, longitude double, "
    "altitude_ft int, source string"
)


def screen_positions(
    df: DataFrame,
    weather: str,
    *,
    shifts: Sequence[int] = (0, -4000, -2000, 2000, 4000),
    band_ft: tuple[float, float] = (28000, 41000),
    engine_efficiency: float = 0.35,
    columns: PositionColumns = CONTRACT_COLUMNS,
    partitions: int | None = None,
    layout: str = "round_robin",
    reuse: bool = True,
) -> DataFrame:
    """Add `day`, a PCR flag per shift, `temperature_k` and `rhi` to every row of `df`."""
    if partitions:
        key = "icao24" if "icao24" in df.columns else "icao"
        df = df.repartition(partitions, key) if layout == "aircraft" else df.repartition(partitions)
    fields = list(df.schema.fields) + [T.StructField("day", T.StringType())]
    fields += [T.StructField(flag_column(s), T.ByteType()) for s in shifts]
    fields += [T.StructField("temperature_k", T.DoubleType()), T.StructField("rhi", T.DoubleType())]
    fn = partial(
        classify,
        weather=weather,
        shifts=tuple(shifts),
        band_ft=tuple(band_ft),
        engine_efficiency=engine_efficiency,
        columns=columns,
        reuse=reuse,
    )
    return df.mapInPandas(fn, T.StructType(fields))


def flights_for_screening(flights: DataFrame) -> DataFrame:
    """`flights` rows plus the recorded altitude in whole feet (ADS-B reports feet)."""
    return flights.withColumn(
        "altitude_ft", F.round(F.col("baro_altitude_m") / F.lit(FT_TO_M)).cast("int")
    )


def screen_flights(flights: DataFrame, weather: str, **kwargs) -> DataFrame:
    """The `waypoints` table: every `flights` column plus altitude in feet, UTC hour,
    `temperature_k`, `rhi` and the PCR flags."""
    out = screen_positions(
        flights_for_screening(flights), weather, columns=FLIGHTS_COLUMNS, **kwargs
    ).drop("day")
    return out.withColumn("hour_utc", F.hour("ts"))


def contract_filter(df: DataFrame, region: Box, min_altitude_m: float) -> DataFrame:
    """Keep contract rows that are valid cruise positions inside the region."""
    return df.filter(
        region.contains(F.col("latitude"), F.col("longitude"))
        & (F.col("altitude_ft") * F.lit(FT_TO_M) >= min_altitude_m)
        & F.col("icao").rlike("^[0-9a-fA-F]{6}$")
        & F.col("timestamp").isNotNull()
    )


def flights_as_contract(flights: DataFrame) -> DataFrame:
    """`flights` rows in the streaming contract schema (for replaying them as a stream)."""
    return flights_for_screening(flights).select(
        F.col("icao24").alias("icao"),
        F.col("ts").alias("timestamp"),
        F.col("lat").alias("latitude"),
        F.col("lon").alias("longitude"),
        "altitude_ft",
        "source",
    )
