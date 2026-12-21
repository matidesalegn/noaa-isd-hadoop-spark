from datetime import datetime

import pytest
from pyspark.sql import functions as F

from isd_pipeline import parsing as p

LINES = [
    "2024 01 01 00   -70  -130 10208   318    61 -9999 -9999 -9999",
    "2024 07 15 12   412   215 10050    90    35     2    -1    20",
    "2024 07 15 13 -9999 -9999 -9999 -9999 -9999 -9999 -9999 -9999",
    "garbage line",
]


def df(spark, lines, station="600010-99999"):
    return spark.createDataFrame([(station, line) for line in lines], ["station_id", "line"])


def test_station_from_path(spark):
    paths = spark.createDataFrame([("hdfs:///data/raw/year=2024/600010-99999-2024.gz",),
                                   ("file:/x/A00001-12345-2023.gz",)], ["p"])
    assert [r[0] for r in paths.select(p.station_from_path(F.col("p"))).collect()] == \
        ["600010-99999", "A00001-12345"]


def test_parse_scales_and_handles_missing(spark):
    rows = p.parse_lines(df(spark, LINES)).collect()
    first, hot, empty, bad = rows
    assert first.obs_ts == datetime(2024, 1, 1, 0)
    assert first.air_temp_c == pytest.approx(-7.0)
    assert first.dew_point_c == pytest.approx(-13.0)
    assert first.sea_level_pressure_hpa == pytest.approx(1020.8)
    assert first.wind_speed_ms == pytest.approx(6.1)
    assert first.sky_cover_code is None and first.precip_1h_mm is None
    assert hot.air_temp_c == pytest.approx(41.2)
    assert hot.precip_1h_mm == 0.0 and hot.precip_1h_trace is True   # -1 = trace
    assert hot.precip_6h_mm == pytest.approx(2.0)
    assert empty.air_temp_c is None and empty.parse_ok
    assert bad.parse_ok is False


def test_bounds_null_out_impossible_values(spark):
    d = spark.createDataFrame([(70.0,), (25.0,)], ["air_temp_c"])
    out = [r[0] for r in p.apply_bounds(d, {"air_temp_c": (-90, 60)}).collect()]
    assert out == [None, 25.0]


def test_humidity_and_wet_bulb_reference_values(spark):
    d = spark.createDataFrame([(20.0, 20.0), (20.0, 9.3), (35.0, 26.0)], ["air_temp_c", "dew_point_c"])
    rows = p.add_derived(d).collect()
    assert rows[0].relative_humidity_pct == pytest.approx(100.0, abs=0.2)
    assert rows[1].relative_humidity_pct == pytest.approx(50.0, abs=1.0)
    # Stull (2011): T=20 C, RH=50% -> Tw ~ 13.7 C
    assert rows[1].wet_bulb_c == pytest.approx(13.7, abs=0.2)
    assert 27.0 < rows[2].wet_bulb_c < 29.0


def test_station_history(spark):
    h = spark.createDataFrame(
        [("634500", "99999", "ADDIS ABABA BOLE", "ET", "", "HAAB", "+08.978", "+038.799", "+2354.0",
          "19570101", "20241231"),
         ("634500", "99999", "ADDIS ABABA BOLE", "ET", "", "HAAB", "+08.978", "+038.799", "+2354.0",
          "19570101", "20241231")],
        ["USAF", "WBAN", "STATION NAME", "CTRY", "STATE", "ICAO", "LAT", "LON", "ELEV(M)", "BEGIN", "END"])
    rows = p.parse_station_history(h).collect()
    assert len(rows) == 1
    assert rows[0].station_id == "634500-99999" and rows[0].country_code == "ET"
    assert rows[0].latitude == pytest.approx(8.978)
