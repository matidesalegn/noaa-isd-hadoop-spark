"""Performance experiments on the cluster, with real timings written to benchmarks/results.

Each experiment runs the same logical query under different physical choices and
records the median wall time of N runs. Actions use the `noop` sink so we time the
full computation without the cost of writing results.

    isd-bench --year 2024 --repeats 3 --experiments all
"""
from __future__ import annotations

import argparse
import json
import logging
import platform
import statistics
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from isd_pipeline import config
from isd_pipeline.jobs.common import hdfs_dir_size, spark_session
from isd_pipeline.parsing import parse_lines, station_from_path

log = logging.getLogger("isd_bench")
BENCH_ROOT = "hdfs:///bench"


def run_noop(df: DataFrame) -> None:
    df.write.format("noop").mode("overwrite").save()


def timeit(fn: Callable[[], None], repeats: int) -> dict:
    times = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        fn()
        times.append(round(time.perf_counter() - t0, 2))
    return {"median_s": round(statistics.median(times), 2), "runs_s": times}


class Bench:
    def __init__(self, spark: SparkSession, cfg: dict, year: int, repeats: int):
        self.spark, self.cfg, self.year, self.repeats = spark, cfg, year, repeats
        self.paths = cfg["paths"]

    def conf(self, **kv):
        for k, v in kv.items():
            self.spark.conf.set(k.replace("__", "."), str(v))

    def silver(self) -> DataFrame:
        return self.spark.read.parquet(self.paths["silver"]).where(F.col("year") == self.year)

    # 1. Small files: raw gzip text vs compacted bronze Parquet --------------------
    def small_files(self) -> list[dict]:
        raw_path = f"{self.paths['raw']}/year={self.year}"
        rb, rf = hdfs_dir_size(self.spark, raw_path)
        bb, bf = hdfs_dir_size(self.spark, f"{self.paths['bronze']}/year={self.year}")

        def agg(lines: DataFrame) -> DataFrame:
            return parse_lines(lines).groupBy("station_id").agg(F.avg("air_temp_c"), F.count("*"))

        def raw_q():
            lines = self.spark.read.text(raw_path).select(
                station_from_path(F.input_file_name()).alias("station_id"), F.col("value").alias("line"))
            run_noop(agg(lines))

        def bronze_q():
            run_noop(agg(self.spark.read.parquet(self.paths["bronze"]).where(F.col("year") == self.year)))

        return [
            {"variant": f"raw gzip text ({rf} files, {rb / 1e6:.0f} MB)", **timeit(raw_q, self.repeats)},
            {"variant": f"bronze parquet ({bf} files, {bb / 1e6:.0f} MB)", **timeit(bronze_q, self.repeats)},
        ]

    # 2/3. File formats, compression, column pruning, partition pruning --------------
    def formats(self) -> list[dict]:
        src = self.silver().drop("year")
        variants = {
            "csv gzip": ("csv", {"compression": "gzip", "header": "true"}),
            "parquet snappy": ("parquet", {"compression": "snappy"}),
            "parquet zstd": ("parquet", {"compression": "zstd"}),
            "orc zstd": ("orc", {"compression": "zstd"}),
        }
        out = []
        for name, (fmt, opts) in variants.items():
            path = f"{BENCH_ROOT}/formats/{fmt}_{opts['compression']}"
            src.write.mode("overwrite").options(**opts).format(fmt).save(path)
            size, files = hdfs_dir_size(self.spark, path)

            def q(path=path, fmt=fmt):
                reader = self.spark.read.format(fmt)
                if fmt == "csv":
                    reader = reader.option("header", "true").schema(src.schema)
                df = reader.load(path)
                run_noop(df.where((F.col("month") == 7) & F.col("station_id").startswith("6"))
                         .agg(F.avg("air_temp_c"), F.max("wet_bulb_c")))
            out.append({"variant": name, "size_mb": round(size / 1e6, 1), "files": files, **timeit(q, self.repeats)})

        def partitioned():
            run_noop(self.silver().where((F.col("month") == 7) & F.col("station_id").startswith("6"))
                     .agg(F.avg("air_temp_c"), F.max("wet_bulb_c")))
        size, files = hdfs_dir_size(self.spark, f"{self.paths['silver']}/year={self.year}")
        out.append({"variant": "parquet zstd, partitioned by month (pruned)", "size_mb": round(size / 1e6, 1),
                    "files": files, **timeit(partitioned, self.repeats)})
        return out

    # 4. Join strategy -------------------------------------------------------------
    def join_strategy(self) -> list[dict]:
        stations = self.spark.read.parquet(self.paths["stations"]).select("station_id", "country_code")

        def q(broadcast: bool):
            def inner():
                st = F.broadcast(stations) if broadcast else stations
                run_noop(self.silver().join(st, "station_id").groupBy("country_code").agg(F.avg("air_temp_c")))
            return inner
        self.conf(spark__sql__autoBroadcastJoinThreshold=-1)
        smj = timeit(q(False), self.repeats)
        bhj = timeit(q(True), self.repeats)
        self.spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
        return [{"variant": "sort-merge join (broadcast disabled)", **smj},
                {"variant": "broadcast hash join", **bhj}]

    # 5. Adaptive Query Execution: shuffle partition coalescing -------------------
    def aqe(self) -> list[dict]:
        def q():
            run_noop(self.silver().groupBy("station_id", F.to_date("obs_ts").alias("d"))
                     .agg(F.max("air_temp_c"), F.min("air_temp_c")))
        out = []
        for enabled in (False, True):
            self.conf(spark__sql__adaptive__enabled=enabled, spark__sql__shuffle__partitions=400)
            out.append({"variant": f"AQE {'on' if enabled else 'off'}, 400 shuffle partitions",
                        **timeit(q, self.repeats)})
        self.conf(spark__sql__adaptive__enabled=True)
        self.spark.conf.unset("spark.sql.shuffle.partitions")
        return out

    # 6. Skewed join: AQE skew handling vs manual salting --------------------------
    def skew(self) -> list[dict]:
        stations = self.spark.read.parquet(self.paths["stations"])
        hourly = self.silver().join(F.broadcast(stations.select("station_id", "country_code")), "station_id")
        share = (hourly.groupBy("country_code").count()
                 .orderBy(F.desc("count")).limit(1).collect()[0])
        total = hourly.count()
        # A country-level dimension; broadcast disabled to force a shuffle join on a skewed key.
        dim = stations.groupBy("country_code").agg(F.count("*").alias("stations_listed"),
                                                   F.avg("elevation_m").alias("mean_elev"))
        self.conf(spark__sql__autoBroadcastJoinThreshold=-1, spark__sql__shuffle__partitions=64)

        def plain():
            run_noop(hourly.join(dim, "country_code").groupBy("station_id").agg(F.avg("air_temp_c")))

        def salted(n=16):
            salted_fact = hourly.withColumn("salt", (F.rand(7) * n).cast("int"))
            salted_dim = dim.crossJoin(self.spark.range(n).withColumnRenamed("id", "salt"))
            run_noop(salted_fact.join(salted_dim, ["country_code", "salt"])
                     .groupBy("station_id").agg(F.avg("air_temp_c")))

        out = []
        self.conf(spark__sql__adaptive__enabled=True, spark__sql__adaptive__skewJoin__enabled=False,
                  spark__sql__adaptive__coalescePartitions__enabled=False)
        out.append({"variant": "shuffle join, no skew handling", **timeit(plain, self.repeats)})
        self.conf(spark__sql__adaptive__skewJoin__enabled=True,
                  spark__sql__adaptive__skewJoin__skewedPartitionThresholdInBytes="64MB")
        out.append({"variant": "AQE skew join", **timeit(plain, self.repeats)})
        self.conf(spark__sql__adaptive__skewJoin__enabled=False)
        out.append({"variant": "manual salting (16 salts)", **timeit(salted, self.repeats)})
        for k in ("spark.sql.autoBroadcastJoinThreshold", "spark.sql.shuffle.partitions",
                  "spark.sql.adaptive.skewJoin.enabled", "spark.sql.adaptive.coalescePartitions.enabled",
                  "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes"):
            self.spark.conf.unset(k)
        out[0]["note"] = (f"largest key {share['country_code']} = {share['count'] / total:.0%} "
                          f"of {total:,} rows that join to a station")
        return out


    # 7. Spark doing the Hadoop Streaming job's work (mapreduce/run_streaming.sh) ------------
    def mapreduce_equivalent(self, pattern: str = "6*") -> list[dict]:
        src = f"{self.paths['raw']}/year={self.year}/{pattern}.gz"

        def q():
            lines = self.spark.read.text(src).select(
                station_from_path(F.input_file_name()).alias("station_id"), F.col("value").alias("line"))
            run_noop(parse_lines(lines).where(F.col("air_temp_c").isNotNull())
                     .groupBy("station_id").agg(F.max("air_temp_c"), F.min("air_temp_c"), F.count("*")))
        return [{"variant": f"Spark on raw files {pattern}.gz (same input as the MapReduce job)",
                 **timeit(q, self.repeats)}]


EXPERIMENTS = ["small_files", "formats", "join_strategy", "aqe", "skew", "mapreduce_equivalent"]


def to_markdown(result: dict) -> str:
    lines = [f"# Benchmarks, {result['year']} ({result['rows']:,} hourly rows)", "",
             f"Run {result['started_at']} on {result['cluster']}. Median of {result['repeats']} runs.", ""]
    for name, rows in result["experiments"].items():
        lines += [f"## {name}", "", "| variant | median (s) | runs (s) | size (MB) | files | note |",
                  "|---|---:|---|---:|---:|---|"]
        for r in rows:
            lines.append(f"| {r['variant']} | {r['median_s']} | {', '.join(map(str, r['runs_s']))} | "
                         f"{r.get('size_mb', '')} | {r.get('files', '')} | {r.get('note', '')} |")
        lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="isd-bench", description=__doc__)
    p.add_argument("--year", type=int, required=True)
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--experiments", nargs="+", default=["all"])
    p.add_argument("--out", default="benchmarks/results")
    p.add_argument("--config", default=None)
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    names = EXPERIMENTS if args.experiments == ["all"] else args.experiments

    spark = spark_session(f"isd-bench-{args.year}")
    sc = spark.sparkContext
    bench = Bench(spark, config.load(args.config), args.year, args.repeats)
    result = {
        "year": args.year, "repeats": args.repeats, "rows": bench.silver().count(),
        "started_at": datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC"),
        "cluster": f"YARN, {sc.getConf().get('spark.executor.instances', '?')} executors x "
                   f"{sc.getConf().get('spark.executor.cores', '?')} cores x "
                   f"{sc.getConf().get('spark.executor.memory', '?')}, Spark {spark.version}, "
                   f"host {platform.machine()}",
        "experiments": {},
    }
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M")
    try:
        for name in names:
            log.info("experiment %s", name)
            result["experiments"][name] = getattr(bench, name)()
            log.info("%s -> %s", name, json.dumps(result["experiments"][name]))
            (out_dir / f"bench_{args.year}_{stamp}.json").write_text(json.dumps(result, indent=2))
            (out_dir / f"bench_{args.year}_{stamp}.md").write_text(to_markdown(result))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
