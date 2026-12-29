"""Daily air quality and weather pipeline for six Indian cities.

Extract   -> call two Open-Meteo APIs (air quality and weather)
Transform -> clean the data with pandas
Load      -> upsert it into a SQLite database and log the run
Alert     -> note cities whose PM2.5 was too high yesterday
Report    -> run the SQL in queries.sql and write REPORT.md

Run it:        python pipeline.py
Load history:  python pipeline.py --days 30
"""
import argparse
import csv
import json
import logging
import sqlite3
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests

BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
DB_PATH = DATA_DIR / "air_quality.db"
CITIES_PATH = BASE_DIR / "cities.csv"
QUERIES_PATH = BASE_DIR / "queries.sql"
REPORT_PATH = BASE_DIR / "REPORT.md"
ALERTS_PATH = BASE_DIR / "alerts.md"

AIR_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
POLLUTANTS = ["pm2_5", "pm10", "nitrogen_dioxide", "ozone"]
WEATHER = ["temperature_2m", "relative_humidity_2m", "wind_speed_10m", "precipitation"]
# Temperature can be below zero. These weather values cannot.
WEATHER_NON_NEGATIVE = ["relative_humidity_2m", "wind_speed_10m", "precipitation"]
ALERT_PM25 = 90  # daily average above this is "Poor" or worse
IST = ZoneInfo("Asia/Kolkata")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("pipeline")


def read_cities():
    #"""Read the list of cities from cities.csv."""
    with open(CITIES_PATH, newline="", encoding="utf-8") as file:
        return [
            {
                "city_id": int(row["city_id"]),
                "city": row["city"],
                "state": row["state"],
                "latitude": float(row["latitude"]),
                "longitude": float(row["longitude"]),
            }
            for row in csv.DictReader(file)
        ]


# ---------- EXTRACT ----------
def extract(url, city, variables, days):
    """Ask an API for one city's hourly data. Try up to 3 times."""
    params = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "hourly": ",".join(variables),
        "timezone": "Asia/Kolkata",
        "past_days": days,  # the overlap fills in any run that was missed
        "forecast_days": 1,
    }
    for attempt in range(1, 4):
        try:
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()
            return response.json()
        except requests.RequestException as error:
            log.warning("%s: attempt %d failed: %s", city["city"], attempt, error)
            if attempt == 3:
                raise
            time.sleep(5 * attempt)


# ---------- TRANSFORM ----------
def transform(payload, city_id, now, non_negative=POLLUTANTS):
    """Turn one API response into a clean table. `now` is the current time in India."""
    df = pd.DataFrame(payload["hourly"]).rename(columns={"time": "measured_at"})
    df["measured_at"] = pd.to_datetime(df["measured_at"])

    # The APIs also return forecast hours. Keep only hours that have already happened.
    df = df[df["measured_at"] <= now.replace(tzinfo=None)].copy()

    value_columns = [column for column in df.columns if column != "measured_at"]
    for column in value_columns:
        values = pd.to_numeric(df[column], errors="coerce")
        if column in non_negative:
            values = values.where(values >= 0)  # impossible value -> missing
        df[column] = values

    df = df.dropna(subset=value_columns, how="all")
    df = df.drop_duplicates(subset="measured_at")
    df["measured_at"] = df["measured_at"].dt.strftime("%Y-%m-%d %H:%M")
    df.insert(0, "city_id", city_id)
    return df.reset_index(drop=True)


def check_quality(df, city_name, column):
    """Stop the pipeline if the data looks broken."""
    if len(df) < 24:
        raise ValueError(f"{city_name}: only {len(df)} usable rows, expected at least 24")
    if df[column].isna().mean() > 0.5:
        raise ValueError(f"{city_name}: more than half of the {column} values are missing")


# ---------- LOAD ----------
def create_tables(connection):
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS dim_city (
            city_id   INTEGER PRIMARY KEY,
            city      TEXT NOT NULL,
            state     TEXT NOT NULL,
            latitude  REAL NOT NULL,
            longitude REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS fact_air_quality (
            city_id          INTEGER NOT NULL REFERENCES dim_city (city_id),
            measured_at      TEXT NOT NULL,
            pm2_5            REAL,
            pm10             REAL,
            nitrogen_dioxide REAL,
            ozone            REAL,
            PRIMARY KEY (city_id, measured_at)
        );
        CREATE TABLE IF NOT EXISTS fact_weather (
            city_id              INTEGER NOT NULL REFERENCES dim_city (city_id),
            measured_at          TEXT NOT NULL,
            temperature_2m       REAL,
            relative_humidity_2m REAL,
            wind_speed_10m       REAL,
            precipitation        REAL,
            PRIMARY KEY (city_id, measured_at)
        );
        CREATE TABLE IF NOT EXISTS pipeline_runs (
            run_id             INTEGER PRIMARY KEY,
            run_at             TEXT NOT NULL,
            days_requested     INTEGER NOT NULL,
            air_rows_added     INTEGER NOT NULL,
            weather_rows_added INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS alerts (
            city_id   INTEGER NOT NULL REFERENCES dim_city (city_id),
            day       TEXT NOT NULL,
            avg_pm2_5 REAL NOT NULL,
            PRIMARY KEY (city_id, day)
        );
        """
    )


def load_cities(connection, cities):
    connection.executemany(
        """
        INSERT INTO dim_city (city_id, city, state, latitude, longitude)
        VALUES (:city_id, :city, :state, :latitude, :longitude)
        ON CONFLICT (city_id) DO UPDATE SET
            city = excluded.city, state = excluded.state,
            latitude = excluded.latitude, longitude = excluded.longitude
        """,
        cities,
    )


def load_readings(connection, df, table="fact_air_quality"):
    """Upsert: insert new hours, update hours we already have. Safe to run twice."""
    columns = list(df.columns)
    updates = [c for c in columns if c not in ("city_id", "measured_at")]
    sql = (
        f"INSERT INTO {table} ({', '.join(columns)}) "
        f"VALUES ({', '.join(':' + c for c in columns)}) "
        "ON CONFLICT (city_id, measured_at) DO UPDATE SET "
        + ", ".join(f"{c} = excluded.{c}" for c in updates)
    )
    connection.executemany(sql, df.astype(object).where(df.notna(), None).to_dict("records"))


def count_rows(connection, table):
    return connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


# ---------- ALERT ----------
def find_new_alerts(connection, now):
    """Record cities whose average PM2.5 yesterday was too high. Return only new ones."""
    yesterday = (now - timedelta(days=1)).strftime("%Y-%m-%d")
    rows = connection.execute(
        """
        SELECT f.city_id, c.city, ROUND(AVG(f.pm2_5), 1)
        FROM fact_air_quality AS f
        JOIN dim_city AS c ON c.city_id = f.city_id
        WHERE date(f.measured_at) = ?
        GROUP BY f.city_id, c.city
        HAVING AVG(f.pm2_5) > ?
        """,
        (yesterday, ALERT_PM25),
    ).fetchall()

    messages = []
    for city_id, city, average in rows:
        cursor = connection.execute(
            "INSERT OR IGNORE INTO alerts (city_id, day, avg_pm2_5) VALUES (?, ?, ?)",
            (city_id, yesterday, average),
        )
        if cursor.rowcount == 1:  # 0 means we already alerted for this city and day
            messages.append(f"- {city}: average PM2.5 of {average} µg/m³ on {yesterday}")
    return messages


def write_alerts(messages):
    """The workflow opens a GitHub issue when this file exists."""
    ALERTS_PATH.unlink(missing_ok=True)
    if messages:
        ALERTS_PATH.write_text("\n".join(messages) + "\n", encoding="utf-8")


# ---------- REPORT ----------
def read_queries(text):
    """Split queries.sql into (title, sql) pairs."""
    queries = []
    for block in text.split("-- title:")[1:]:
        title, sql = block.split("\n", 1)
        queries.append((title.strip(), sql.strip()))
    return queries


def to_markdown(cursor):
    headers = [column[0] for column in cursor.description]
    lines = ["| " + " | ".join(headers) + " |", "|" + " --- |" * len(headers)]
    for row in cursor.fetchall():
        lines.append("| " + " | ".join("" if v is None else str(v) for v in row) + " |")
    return "\n".join(lines)


def write_report(connection, now):
    parts = [
        "# Air quality report",
        f"Last updated: {now:%d %b %Y, %H:%M} IST. PM values are in µg/m³ and are model estimates.",
    ]
    for title, sql in read_queries(QUERIES_PATH.read_text(encoding="utf-8")):
        parts.append(f"## {title}")
        parts.append(to_markdown(connection.execute(sql)))
    REPORT_PATH.write_text("\n\n".join(parts) + "\n", encoding="utf-8")


def main(days=3):
    now = datetime.now(IST)
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    cities = read_cities()

    raw, air, weather = {}, [], []
    for city in cities:
        name = city["city"]
        raw[name] = {
            "air": extract(AIR_URL, city, POLLUTANTS, days),
            "weather": extract(WEATHER_URL, city, WEATHER, days),
        }
        air_df = transform(raw[name]["air"], city["city_id"], now)
        weather_df = transform(
            raw[name]["weather"], city["city_id"], now, non_negative=WEATHER_NON_NEGATIVE
        )
        check_quality(air_df, name, "pm2_5")
        check_quality(weather_df, name, "temperature_2m")
        air.append(air_df)
        weather.append(weather_df)
        log.info("%s: %d air rows, %d weather rows", name, len(air_df), len(weather_df))

    # Keep an untouched copy of what the APIs sent, so data can be reprocessed later.
    (RAW_DIR / f"{now:%Y-%m-%d_%H%M}.json").write_text(json.dumps(raw), encoding="utf-8")

    connection = sqlite3.connect(DB_PATH)
    try:
        create_tables(connection)
        with connection:  # one transaction: everything is saved, or nothing
            load_cities(connection, cities)
            air_before = count_rows(connection, "fact_air_quality")
            weather_before = count_rows(connection, "fact_weather")
            for df in air:
                load_readings(connection, df, "fact_air_quality")
            for df in weather:
                load_readings(connection, df, "fact_weather")
            connection.execute(
                "INSERT INTO pipeline_runs "
                "(run_at, days_requested, air_rows_added, weather_rows_added) VALUES (?, ?, ?, ?)",
                (
                    f"{now:%Y-%m-%d %H:%M}",
                    days,
                    count_rows(connection, "fact_air_quality") - air_before,
                    count_rows(connection, "fact_weather") - weather_before,
                ),
            )
            alerts = find_new_alerts(connection, now)
        write_alerts(alerts)
        write_report(connection, now)
        log.info(
            "Done. %d air rows in the database, %d new alerts.",
            count_rows(connection, "fact_air_quality"),
            len(alerts),
        )
    finally:
        connection.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Air quality pipeline")
    parser.add_argument("--days", type=int, default=3, help="past days to load, 1 to 92")
    args = parser.parse_args()
    if not 1 <= args.days <= 92:
        parser.error("--days must be between 1 and 92")
    main(args.days)
