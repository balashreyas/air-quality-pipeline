# Indian Cities Air Quality Pipeline

An automated data pipeline that collects hourly air quality and weather data for six Indian cities every day, cleans it, stores it in a database and publishes a SQL report.

**Latest results:** [REPORT.md](REPORT.md)

```mermaid
flowchart LR
    A[Air quality API] -->|extract| B[Raw JSON]
    W[Weather API] -->|extract| B
    B -->|clean with pandas| C[Quality checks]
    C -->|upsert| D[(SQLite star schema)]
    D -->|SQL| E[REPORT.md]
    D --> G[Streamlit dashboard]
    D --> H[GitHub issue alerts]
    F[GitHub Actions, daily] -.runs.-> A
```

## Tools
Python, pandas, SQL (SQLite), GitHub Actions, Streamlit, pytest

## Features
- **Two sources:** air quality and weather, joined by city and hour
- **Safe reruns:** upserts, so running twice never duplicates rows
- **Backfill:** load up to 92 past days from the "Run workflow" button
- **Data checks:** the run fails if a city has too little data
- **Run log:** `pipeline_runs` records how many rows each run added
- **Alerts:** a GitHub issue when a city's daily PM2.5 average is above 90, or when a run fails
- **Dashboard:** `dashboard.py`, a Streamlit app
- **SQL report:** joins, CTEs and window functions in `queries.sql`

## Data model
- `dim_city`: one row per city
- `fact_air_quality`: one row per city per hour (PM2.5, PM10, NO2, ozone)
- `fact_weather`: one row per city per hour (temperature, humidity, wind, rain)
- `pipeline_runs` and `alerts`: what the pipeline did

## Run it
```
pip install -r requirements.txt
python -m pytest
python pipeline.py --days 30
streamlit run dashboard.py
```

## Limitations
- Values are estimates from an atmospheric model, not readings from ground sensors.
- The wind comparison shows a pattern across cities, not proof of cause.
- The PM2.5 band uses PM2.5 alone, so it is not an official Air Quality Index.
- Storing a database file in Git suits a small demo, not a large system.

## Data credit
Weather and air quality data from [Open-Meteo](https://open-meteo.com/). Air quality is based on the CAMS global forecasts of the Copernicus Atmosphere Monitoring Service.
