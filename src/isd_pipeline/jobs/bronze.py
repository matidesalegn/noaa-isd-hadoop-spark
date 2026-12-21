"""Bronze: compact tens of thousands of small .gz station files into block-sized Parquet.

Raw ISD-Lite is one gzip file per station per year (~13k files of ~50 KB a year).
On HDFS that is the classic small-files problem: every file costs NameNode memory and,
because gzip is not splittable, at least one task slot of scheduling overhead.
Bronze keeps every line unchanged (lossless) but stores it as ~128 MB Parquet files,
partitioned by year, so every later job reads a few large files instead.
"""
from __future__ import annotations

import math

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from isd_pipeline import quality as dq
from isd_pipeline.jobs.common import hdfs_dir_size, log, timed
from isd_pipeline.parsing import station_from_path


def run(spark: SparkSession, cfg: dict, years: list[int], run_id: str) -> None:
    raw, out = cfg["paths"]["raw"], cfg["paths"]["bronze"]
    target = cfg["bronze"]["target_file_mb"] * 1024 * 1024
    results = []
    for year in years:
        src = f"{raw}/year={year}"
        raw_bytes, raw_files = hdfs_dir_size(spark, src)
        if raw_files == 0:
            raise FileNotFoundError(f"no raw files under {src}; run scripts/hdfs_ingest.sh first")
        with timed(f"bronze {year}: {raw_files} files, {raw_bytes / 1e6:.0f} MB gz"):
            lines = (
                spark.read.text(src)
                .select(station_from_path(F.input_file_name()).alias("station_id"),
                        F.col("value").alias("line"),
                        F.lit(year).alias("year"),
                        F.input_file_name().alias("_source_file"),
                        F.lit(run_id).alias("_run_id"))
            )
            # Compressed Parquet is ~2x smaller than the gz text it replaces is wide;
            # estimate output files from input size and aim for one block per file.
            n_files = max(1, math.ceil(raw_bytes * 1.2 / target))
            (lines.repartition(n_files, "station_id")
                  .sortWithinPartitions("station_id")
                  .write.mode("overwrite").partitionBy("year").parquet(out))   # dynamic: only this year
            written = spark.read.parquet(out).where(F.col("year") == year)
            n = written.count()
            out_bytes, out_files = hdfs_dir_size(spark, f"{out}/year={year}")
            log.info("bronze %s: %d lines, %d files -> %d files (%.0f MB)", year, n, raw_files,
                     out_files, out_bytes / 1e6)
            results += [dq.min_rows(written, f"bronze[{year}]", 1, total=n),
                        dq.null_ratio(written, f"bronze[{year}]", "station_id", 0.0, total=n)]
    dq.record(spark, results, cfg["paths"]["quality"], run_id)
