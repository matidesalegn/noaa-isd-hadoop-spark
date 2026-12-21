from __future__ import annotations

import logging
import time
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime

from pyspark.sql import SparkSession

log = logging.getLogger("isd_pipeline")


def new_run_id() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]


def spark_session(app: str, extra: dict | None = None) -> SparkSession:
    """Master, executors etc. come from spark-defaults.conf (YARN) or SPARK_MASTER for tests."""
    b = SparkSession.builder.appName(app)
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


@contextmanager
def timed(step: str):
    t0 = time.perf_counter()
    log.info("%s started", step)
    yield
    log.info("%s finished in %.1fs", step, time.perf_counter() - t0)


def hdfs_dir_size(spark: SparkSession, path: str) -> tuple[int, int]:
    """(bytes, files) under a path, via the Hadoop FileSystem API."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return 0, 0
    cs = fs.getContentSummary(p)
    return int(cs.getLength()), int(cs.getFileCount())
