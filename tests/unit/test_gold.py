from datetime import date, datetime

from isd_pipeline.jobs.gold import country_monthly, station_daily


def test_station_daily_and_country_monthly(spark):
    hours = [("634500-99999", datetime(2024, 3, 1, h), 2024, 3, 30.0 + (h % 12), 50.0, 25.0,
              0.5 if h == 3 else None, 3.0) for h in range(24)]
    hours += [("634500-99999", datetime(2024, 3, 2, h), 2024, 3, 20.0, 40.0, 14.0, None, 1.0) for h in range(10)]
    hourly = spark.createDataFrame(hours, "station_id string, obs_ts timestamp, year int, month int, "
                                          "air_temp_c double, relative_humidity_pct double, wet_bulb_c double, "
                                          "precip_1h_mm double, wind_speed_ms double")
    daily = station_daily(hourly, min_hours=18)
    by_day = {r.obs_date: r for r in daily.collect()}
    d1 = by_day[date(2024, 3, 1)]
    assert d1.temp_hours == 24 and d1.is_complete
    assert d1.tmax_c == 41.0 and d1.precip_mm == 0.5
    assert by_day[date(2024, 3, 2)].is_complete is False

    stations = spark.createDataFrame([("634500-99999", "ET")], ["station_id", "country_code"])
    cm = country_monthly(daily, stations, heat_c=40.0, wb_c=28.0).collect()
    assert len(cm) == 1
    assert cm[0].station_days == 1                  # incomplete day excluded
    assert cm[0].extreme_heat_station_days == 1
    assert cm[0].dangerous_wet_bulb_station_days == 0
