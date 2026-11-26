"""Spark session settings shared by every job."""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping

from pyspark.sql import SparkSession


def spark_session(
    app_name: str,
    master: str | None = None,
    shuffle_partitions: int = 12,
    local_dir: str | None = None,
    driver_memory: str = "2g",
    conf: Mapping[str, str] | None = None,
) -> SparkSession:
    """UTC session. On a local master, bind to localhost and size the driver."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        # Weather screening runs in pandas on the workers; keep Arrow batches moderate.
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", "32000")
    )
    if master:
        builder = builder.master(master)
        if master.startswith("local"):
            os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
            builder = builder.config("spark.driver.memory", driver_memory)
    if local_dir:
        builder = builder.config("spark.local.dir", local_dir)
    for key, value in (conf or {}).items():
        builder = builder.config(key, value)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
