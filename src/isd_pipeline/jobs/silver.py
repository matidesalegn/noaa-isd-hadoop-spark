"""Silver: typed hourly observations, partitioned by year/month, sorted by station.

Idempotent: dynamic partition overwrite replaces exactly the months being rebuilt.
"""
from __future__ import annotations

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from isd_pipeline import quality as dq
from isd_pipeline.jobs.common import timed
from isd_pipeline.parsing import add_derived, apply_bounds, parse_lines, parse_station_history


def build_stations(spark: SparkSession, cfg: dict) -> None:
    hist = spark.read.option("header", True).csv(cfg["paths"]["metadata"])
    parse_station_history(hist).coalesce(1).write.mode("overwrite").parquet(cfg["paths"]["stations"])


def run(spark: SparkSession, cfg: dict, years: list[int], run_id: str) -> None:
    out = cfg["paths"]["silver"]
    bounds = {k: tuple(v) for k, v in cfg["silver"]["bounds"].items()}
    with timed("stations"):
        build_stations(spark, cfg)
    bronze = spark.read.parquet(cfg["paths"]["bronze"]).where(F.col("year").isin(years))
    with timed(f"silver {years}"):
        parsed = parse_lines(bronze)
        good = add_derived(apply_bounds(parsed.where(F.col("parse_ok") & F.col("obs_ts").isNotNull()), bounds))
        # One shuffle for everything: hash-partition by (year, month) so each task owns whole
        # output partitions (one file per month). The de-duplication window is keyed on
        # (year, month, station_id, obs_ts); hash partitioning on a subset of those keys
        # already satisfies it, so Spark adds no second shuffle, and the window's sort order
        # is reused for the final sort. A station occasionally reports the same hour twice;
        # keep the most complete row.
        w = Window.partitionBy("year", "month", "station_id", "obs_ts").orderBy(
            F.col("air_temp_c").isNull(), F.col("dew_point_c").isNull())
        (good.repartition("year", "month")
             .withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "parse_ok")
             .sortWithinPartitions("year", "month", "station_id", "obs_ts")
             .write.mode("overwrite").partitionBy("year", "month").parquet(out))

    written = spark.read.parquet(out).where(F.col("year").isin(years))
    total = written.count()
    # Bad lines are not written anywhere, so count them from bronze with a cheap filter on the
    # line itself (column count) instead of re-running the whole parse.
    n_bad = bronze.where(F.size(F.split(F.trim("line"), r"\s+")) != 12).count()
    dq.record(spark, [
        dq.min_rows(written, "silver", 1, total=total),
        dq.Result("silver", "unparseable_lines", n_bad == 0, n_bad, 0, severity="warn"),
        dq.lines_without_a_row(bronze, "silver", total),
        dq.null_ratio(written, "silver", "air_temp_c", cfg["silver"]["max_null_temp_ratio"], total=total),
        dq.unique(written.select("station_id", "obs_ts"), "silver", ["station_id", "obs_ts"]),
    ], cfg["paths"]["quality"], run_id)
