"""Spark session settings shared by the flight jobs."""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession


def spark_session(
    app_name: str,
    master: str | None = None,
    shuffle_partitions: int = 12,
    local_dir: str | None = None,
) -> SparkSession:
    """UTC session; on a local master, bind to localhost and give the driver 2 GB."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    )
    if master:
        builder = builder.master(master)
        if master.startswith("local"):
            os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
            builder = builder.config("spark.driver.memory", "2g")
    if local_dir:
        builder = builder.config("spark.local.dir", local_dir)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
