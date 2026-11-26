"""Spark Structured Streaming: screen positions for persistent contrails as files arrive.

Contract for producers (see `skytrace.modeling.matching.CONTRACT_SCHEMA`): publish
immutable Parquet files with `icao` string, `timestamp` UTC timestamp, `latitude` and
`longitude` double, `altitude_ft` int and `source` string, under unique names and
atomically (write elsewhere, then link or rename into the inbox). Never change a
published file.

Each micro-batch keeps cruise positions inside the region, screens them against the
daily weather slab and appends them, partitioned by day, to a Parquet sink. The
checkpoint makes the sink exactly-once per file across restarts. A missing slab fails
the batch before it commits; restore the slab and restart with the same checkpoint.

Flight segments need every position of a flight, so they are rebuilt afterwards from
a committed snapshot of the sink (`waypoints_from_stream`).
"""

from __future__ import annotations

import json
import time
from collections.abc import Sequence
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from skytrace.flights.transform import FT_TO_M, Box, add_grid_keys, segment, thin
from skytrace.modeling.matching import CONTRACT_SCHEMA, contract_filter, screen_positions


def start(
    spark: SparkSession,
    inbox: str,
    weather: str,
    output: str,
    checkpoint: str,
    *,
    region: Box,
    min_altitude_m: float,
    shifts: Sequence[int],
    band_ft: tuple[float, float],
    engine_efficiency: float,
    partitions: int = 4,
    watch: bool = False,
    files_per_trigger: int = 1,
    trigger_seconds: int = 10,
) -> StreamingQuery:
    """Replay (drain the inbox, then stop) or watch (keep polling the inbox)."""
    source = (
        spark.readStream.schema(CONTRACT_SCHEMA)
        .option("maxFilesPerTrigger", files_per_trigger)
        .parquet(inbox)
    )
    screened = screen_positions(
        contract_filter(source, region, min_altitude_m),
        weather,
        shifts=shifts,
        band_ft=band_ft,
        engine_efficiency=engine_efficiency,
        partitions=partitions,
    )
    sink = (
        screened.writeStream.format("parquet")
        .partitionBy("day")
        .option("path", output)
        .option("checkpointLocation", checkpoint)
    )
    trigger = {"processingTime": f"{trigger_seconds} seconds"} if watch else {"availableNow": True}
    return sink.trigger(**trigger).start()


def follow(query: StreamingQuery, progress_file: Path, poll_seconds: int = 5) -> list[dict]:
    """Block until the query ends, mirroring its non-empty progress records to JSON."""
    progress_file.parent.mkdir(parents=True, exist_ok=True)
    progress: list[dict] = []
    while True:
        ended = query.awaitTermination(poll_seconds)
        progress = [json.loads(p.json) for p in query.recentProgress if p.numInputRows]
        if progress:
            tmp = progress_file.with_suffix(".tmp")
            tmp.write_text(json.dumps(progress, indent=2))
            tmp.replace(progress_file)
        if ended:
            return progress


def wait_for_rows(query: StreamingQuery, wanted: int, timeout: float = 120) -> None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if query.exception():
            raise RuntimeError(str(query.exception()))
        if sum(p.numInputRows for p in query.recentProgress) >= wanted:
            return
        time.sleep(0.5)
    raise TimeoutError("no committed micro-batch")


def waypoints_from_stream(
    stream_output: DataFrame,
    *,
    thin_seconds: int = 30,
    max_gap_s: float = 1800.0,
    max_ground_speed_ms: float = 350.0,
    max_vertical_rate_ms: float = 1000.0 / 30.0,
    levels: Sequence[int] | None = None,
) -> DataFrame:
    """Committed stream rows -> `waypoints` rows: deduplicate per aircraft and 30 s bin
    (a position delivered in two files counts once), segment and add grid keys."""
    df = stream_output.select(
        F.lower("icao").alias("icao24"),
        F.lit(None).cast("string").alias("callsign"),
        F.col("timestamp").alias("ts"),
        F.col("latitude").alias("lat"),
        F.col("longitude").alias("lon"),
        (F.col("altitude_ft").cast("double") * FT_TO_M).alias("baro_altitude_m"),
        F.lit(None).cast("double").alias("velocity_ms"),
        F.lit(None).cast("double").alias("heading_deg"),
        F.lit(None).cast("double").alias("vertical_rate_ms"),
        "source",
        "altitude_ft",
        *[c for c in stream_output.columns if c.startswith("pcr_")],
        "temperature_k",
        "rhi",
    )
    df = segment(thin(df, thin_seconds), max_gap_s, max_ground_speed_ms, max_vertical_rate_ms)
    df = add_grid_keys(df, levels) if levels else add_grid_keys(df)
    return df.withColumn("hour_utc", F.hour("ts"))
