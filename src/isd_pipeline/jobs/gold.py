"""Gold: station-day summaries, country-month climate and an Africa heat-stress mart."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from isd_pipeline import quality as dq
from isd_pipeline.jobs.common import timed


def station_daily(hourly: DataFrame, min_hours: int) -> DataFrame:
    return (
        hourly.withColumn("obs_date", F.to_date("obs_ts"))
        .groupBy("station_id", "obs_date", "year", "month")
        .agg(
            F.count("air_temp_c").alias("temp_hours"),
            F.min("air_temp_c").alias("tmin_c"),
            F.max("air_temp_c").alias("tmax_c"),
            F.round(F.avg("air_temp_c"), 2).alias("tmean_c"),
            F.round(F.avg("relative_humidity_pct"), 1).alias("rh_mean_pct"),
            F.max("wet_bulb_c").alias("wet_bulb_max_c"),
            F.round(F.sum("precip_1h_mm"), 1).alias("precip_mm"),
            F.count("precip_1h_mm").alias("precip_hours"),
            F.round(F.max("wind_speed_ms"), 1).alias("wind_max_ms"),
        )
        .withColumn("is_complete", F.col("temp_hours") >= min_hours)
    )


def country_monthly(daily: DataFrame, stations: DataFrame, heat_c: float, wb_c: float) -> DataFrame:
    d = daily.where("is_complete").join(F.broadcast(stations.select("station_id", "country_code")),
                                        "station_id")
    return d.groupBy("country_code", "year", "month").agg(
        F.countDistinct("station_id").alias("stations"),
        F.count("*").alias("station_days"),
        F.round(F.avg("tmean_c"), 2).alias("tmean_c"),
        F.round(F.percentile_approx("tmax_c", 0.95), 1).alias("tmax_p95_c"),
        F.max("tmax_c").alias("tmax_record_c"),
        F.sum(F.when(F.col("tmax_c") >= heat_c, 1).otherwise(0)).alias("extreme_heat_station_days"),
        F.sum(F.when(F.col("wet_bulb_max_c") >= wb_c, 1).otherwise(0)).alias("dangerous_wet_bulb_station_days"),
    )


def run(spark: SparkSession, cfg: dict, years: list[int], run_id: str) -> None:
    g, paths = cfg["gold"], cfg["paths"]
    hourly = spark.read.parquet(paths["silver"]).where(F.col("year").isin(years))
    stations = spark.read.parquet(paths["stations"])
    with timed("gold station_daily"):
        daily = station_daily(hourly, g["min_hours_per_day"])
        (daily.repartition("year", "month").sortWithinPartitions("station_id", "obs_date")
              .write.mode("overwrite").partitionBy("year", "month").parquet(f"{paths['gold']}/station_daily"))
    daily = spark.read.parquet(f"{paths['gold']}/station_daily").where(F.col("year").isin(years))
    with timed("gold country_monthly"):
        cm = country_monthly(daily, stations, g["extreme_heat_c"], g["wet_bulb_danger_c"])
        cm.repartition("year").write.mode("overwrite").partitionBy("year").parquet(f"{paths['gold']}/country_monthly")
    cm = spark.read.parquet(f"{paths['gold']}/country_monthly").where(F.col("year").isin(years))
    with timed("gold africa_heat_monthly"):
        (cm.where(F.col("country_code").isin(g["africa"]))
           .withColumn("extreme_heat_share", F.round(F.col("extreme_heat_station_days") / F.col("station_days"), 4))
           .repartition("year").write.mode("overwrite").partitionBy("year")
           .parquet(f"{paths['gold']}/africa_heat_monthly"))
    dq.record(spark, [
        dq.unique(daily.select("station_id", "obs_date"), "gold.station_daily", ["station_id", "obs_date"]),
        dq.unique(cm.select("country_code", "year", "month"), "gold.country_monthly",
                  ["country_code", "year", "month"]),
        dq.min_rows(cm, "gold.country_monthly", 1),
    ], paths["quality"], run_id)
