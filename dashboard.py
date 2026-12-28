"""Live dashboard. Run with: streamlit run dashboard.py"""
import sqlite3
from pathlib import Path

import pandas as pd
import streamlit as st

DB_PATH = Path(__file__).parent / "data" / "air_quality.db"


def load_data():
    connection = sqlite3.connect(DB_PATH)
    try:
        return pd.read_sql_query(
            """
            SELECT c.city, f.measured_at, f.pm2_5, w.temperature_2m, w.wind_speed_10m
            FROM fact_air_quality AS f
            JOIN dim_city AS c ON c.city_id = f.city_id
            LEFT JOIN fact_weather AS w
                   ON w.city_id = f.city_id AND w.measured_at = f.measured_at
            """,
            connection,
            parse_dates=["measured_at"],
        )
    finally:
        connection.close()


st.title("Indian cities air quality")
data = load_data()
all_cities = sorted(data["city"].unique())
chosen = st.multiselect("Cities", all_cities, default=all_cities)
data = data[data["city"].isin(chosen)].dropna(subset=["pm2_5"])
if data.empty:
    st.info("Pick at least one city.")
    st.stop()

st.caption(f"Latest data: {data['measured_at'].max():%d %b %Y, %H:%M} IST. Values are model estimates.")

st.subheader("Latest PM2.5 (µg/m³)")
latest = data.sort_values("measured_at").groupby("city").tail(1).sort_values("city")
columns = st.columns(3)
for position, row in enumerate(latest.itertuples()):
    columns[position % 3].metric(row.city, f"{row.pm2_5:.0f}")

st.subheader("Daily average PM2.5")
daily = data.assign(day=data["measured_at"].dt.date).pivot_table(
    index="day", columns="city", values="pm2_5", aggfunc="mean"
)
st.line_chart(daily)

st.subheader("Wind speed (km/h) against PM2.5")
st.scatter_chart(data.dropna(subset=["wind_speed_10m"]), x="wind_speed_10m", y="pm2_5", color="city")
