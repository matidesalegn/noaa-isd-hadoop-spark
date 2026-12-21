"""Data quality checks: results appended to a Parquet table on HDFS; errors stop the job."""
from __future__ import annotations

import logging
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

log = logging.getLogger(__name__)


class DataQualityError(RuntimeError):
    pass


@dataclass
class Result:
    dataset: str
    check: str
    passed: bool
    observed: float
    threshold: float
    severity: str = "error"
    run_id: str = ""
    checked_at: datetime = field(default_factory=lambda: datetime.now(UTC).replace(tzinfo=None))


def null_ratio(df: DataFrame, dataset: str, column: str, maximum: float, total: int | None = None) -> Result:
    total = total if total is not None else df.count()
    nulls = df.where(F.col(column).isNull()).count()
    ratio = nulls / total if total else 0.0
    return Result(dataset, f"null_ratio({column})", ratio <= maximum, round(ratio, 6), maximum)


def min_rows(df: DataFrame, dataset: str, minimum: int, total: int | None = None) -> Result:
    n = total if total is not None else df.count()
    return Result(dataset, "min_rows", n >= minimum, n, minimum)


def unique(df: DataFrame, dataset: str, keys: list[str]) -> Result:
    d = df.groupBy(*keys).count().where("count > 1").count()
    return Result(dataset, f"unique({','.join(keys)})", d == 0, d, 0)


def all_true(df: DataFrame, dataset: str, column: str, severity: str = "error") -> Result:
    bad = df.where(~F.col(column)).count()
    return Result(dataset, f"all_true({column})", bad == 0, bad, 0, severity)


def record(spark: SparkSession, results: list[Result], path: str, run_id: str) -> None:
    for r in results:
        r.run_id = run_id
        lvl = logging.INFO if r.passed else (logging.ERROR if r.severity == "error" else logging.WARNING)
        log.log(lvl, "DQ %s %s %s observed=%s threshold=%s", "PASS" if r.passed else "FAIL",
                r.dataset, r.check, r.observed, r.threshold)
    if results:
        rows = [asdict(r) for r in results]
        for row in rows:
            row["observed"], row["threshold"] = float(row["observed"]), float(row["threshold"])
        spark.createDataFrame(rows).coalesce(1).write.mode("append").parquet(path)
    failed = [r for r in results if not r.passed and r.severity == "error"]
    if failed:
        raise DataQualityError("failed: " + ", ".join(f"{r.dataset}:{r.check}" for r in failed))
