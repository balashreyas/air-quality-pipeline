"""Small tests. Run with: python -m pytest"""
import sqlite3
from datetime import datetime

import pipeline

NOW = datetime(2026, 12, 28, 12, 0, tzinfo=pipeline.IST)

SAMPLE = {
    "hourly": {
        "time": ["2026-12-28T09:00", "2026-12-28T10:00", "2026-12-28T11:00", "2026-12-28T23:00"],
        "pm2_5": [40.0, -5.0, None, 50.0],
        "pm10": [80.0, 90.0, None, 100.0],
        "nitrogen_dioxide": [10.0, 12.0, None, 9.0],
        "ozone": [30.0, 31.0, None, 29.0],
    }
}


def test_transform_removes_bad_rows():
    df = pipeline.transform(SAMPLE, city_id=1, now=NOW)
    # 11:00 has no values and 23:00 is still in the future
    assert list(df["measured_at"]) == ["2026-12-28 09:00", "2026-12-28 10:00"]
    # the negative value became "missing"
    assert df["pm2_5"].isna().tolist() == [False, True]


def test_loading_twice_does_not_create_duplicates():
    connection = sqlite3.connect(":memory:")
    pipeline.create_tables(connection)
    df = pipeline.transform(SAMPLE, city_id=1, now=NOW)
    pipeline.load_readings(connection, df)
    pipeline.load_readings(connection, df)
    assert connection.execute("SELECT COUNT(*) FROM fact_air_quality").fetchone()[0] == 2


def test_weather_keeps_cold_temperatures_but_not_negative_wind():
    payload = {"hourly": {"time": ["2026-12-28T09:00"], "temperature_2m": [-3.0], "wind_speed_10m": [-1.0]}}
    df = pipeline.transform(payload, city_id=1, now=NOW, non_negative=pipeline.WEATHER_NON_NEGATIVE)
    assert df["temperature_2m"].iloc[0] == -3.0
    assert df["wind_speed_10m"].isna().iloc[0]


def test_an_alert_is_raised_only_once():
    connection = sqlite3.connect(":memory:")
    pipeline.create_tables(connection)
    pipeline.load_cities(connection, pipeline.read_cities())
    connection.execute(
        "INSERT INTO fact_air_quality (city_id, measured_at, pm2_5) VALUES (2, '2026-12-27 10:00', 150)"
    )
    assert len(pipeline.find_new_alerts(connection, NOW)) == 1
    assert pipeline.find_new_alerts(connection, NOW) == []
