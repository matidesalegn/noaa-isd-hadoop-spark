"""ISD-Lite parsing and derived weather variables, as pure DataFrame functions.

ISD-Lite line (fixed width, space separated, always 12 fields):
  year month day hour air_temp dew_point slp wind_dir wind_speed sky_cover precip_1h precip_6h
Temperatures, pressure, wind speed and precipitation are scaled by 10. Missing = -9999.
Trace precipitation = -1. The station is only in the file name: USAF-WBAN-YEAR.gz.
"""
from __future__ import annotations

from collections.abc import Mapping

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

MISSING = -9999
FIELDS = ["year", "month", "day", "hour", "air_temp", "dew_point", "slp",
          "wind_dir", "wind_speed", "sky_cover", "precip_1h", "precip_6h"]
SCALED = {"air_temp": "air_temp_c", "dew_point": "dew_point_c", "slp": "sea_level_pressure_hpa",
          "wind_speed": "wind_speed_ms", "precip_1h": "precip_1h_mm", "precip_6h": "precip_6h_mm"}

FILE_RE = r"([0-9A-Z]{6})-([0-9]{5})-([0-9]{4})\.gz$"


def station_from_path(path: Column) -> Column:
    """'.../010010-99999-2024.gz' -> '010010-99999'."""
    return F.concat_ws("-", F.regexp_extract(path, FILE_RE, 1), F.regexp_extract(path, FILE_RE, 2))


def _num(c: Column) -> Column:
    v = c.try_cast("int")   # Spark 4 runs in ANSI mode: a plain cast fails the job on bad input
    return F.when(v == MISSING, None).otherwise(v)


def parse_lines(lines: DataFrame, line_col: str = "line", station_col: str = "station_id") -> DataFrame:
    """Typed hourly observations from raw lines. Malformed lines get parse_ok = false."""
    parts = F.split(F.trim(F.col(line_col)), r"\s+")
    cols = {name: F.get(parts, i) for i, name in enumerate(FIELDS)}   # null, not an error, if short
    df = lines.select(F.col(station_col).alias("station_id"), F.size(parts).alias("_n"),
                      *[c.alias(n) for n, c in cols.items()])
    out = df.select(
        "station_id",
        F.try_make_timestamp(cols_int("year"), cols_int("month"), cols_int("day"), cols_int("hour"),
                             F.lit(0), F.lit(0)).alias("obs_ts"),
        cols_int("year").alias("year"),
        cols_int("month").alias("month"),
        *[(_num(F.col(raw)) / 10.0).alias(name) for raw, name in SCALED.items() if not raw.startswith("precip")],
        _num(F.col("wind_dir")).alias("wind_dir_deg"),
        _num(F.col("sky_cover")).alias("sky_cover_code"),
        # -1 means a trace amount: store 0.0 so sums stay correct, keep a flag.
        *[F.when(_num(F.col(r)) == -1, 0.0).otherwise(_num(F.col(r)) / 10.0).alias(SCALED[r])
          for r in ("precip_1h", "precip_6h")],
        (_num(F.col("precip_1h")) == -1).alias("precip_1h_trace"),
        (F.col("_n") == 12).alias("parse_ok"),
    )
    return out


def cols_int(name: str) -> Column:
    return F.col(name).try_cast("int")


def apply_bounds(df: DataFrame, bounds: Mapping[str, tuple[float, float]]) -> DataFrame:
    """Null out physically impossible values. They count as missing in the null_ratio check."""
    for col, (lo, hi) in bounds.items():
        df = df.withColumn(col, F.when(F.col(col).between(lo, hi), F.col(col)))
    return df


def relative_humidity(temp_c: Column, dew_c: Column) -> Column:
    """Magnus formula, percent."""
    a, b = 17.625, 243.04
    return F.round(100 * F.exp(a * dew_c / (b + dew_c)) / F.exp(a * temp_c / (b + temp_c)), 1)


def wet_bulb_stull(temp_c: Column, rh: Column) -> Column:
    """Stull (2011) wet-bulb temperature approximation, valid for RH 5-99% and -20..50 C."""
    return F.round(
        temp_c * F.atan(0.151977 * F.sqrt(rh + 8.313659))
        + F.atan(temp_c + rh) - F.atan(rh - 1.676331)
        + 0.00391838 * F.pow(rh, 1.5) * F.atan(0.023101 * rh) - 4.686035,
        2,
    )


def add_derived(df: DataFrame) -> DataFrame:
    rh = relative_humidity(F.col("air_temp_c"), F.col("dew_point_c"))
    return df.withColumn("relative_humidity_pct", F.when(rh.between(0, 100), rh)) \
             .withColumn("wet_bulb_c", wet_bulb_stull(F.col("air_temp_c"), F.col("relative_humidity_pct")))


def parse_station_history(df: DataFrame) -> DataFrame:
    """isd-history.csv -> station dimension keyed like the data files (USAF-WBAN)."""
    def num(c):
        return F.when(F.trim(F.col(c)).isin("", "+000.000", "+0000.0", "-0999.9", "-0999.0"), None) \
            .otherwise(F.col(c).try_cast("double"))
    return df.select(
        F.concat_ws("-", F.col("USAF"), F.col("WBAN")).alias("station_id"),
        F.col("STATION NAME").alias("station_name"),
        F.nullif(F.col("CTRY"), F.lit("")).alias("country_code"),
        F.nullif(F.col("ICAO"), F.lit("")).alias("icao"),
        num("LAT").alias("latitude"), num("LON").alias("longitude"), num("ELEV(M)").alias("elevation_m"),
        F.try_to_date("BEGIN", "yyyyMMdd").alias("begin_date"), F.try_to_date("END", "yyyyMMdd").alias("end_date"),
    ).dropDuplicates(["station_id"])
