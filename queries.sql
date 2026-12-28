-- title: Latest reading in each city
SELECT city, measured_at, pm2_5, pm10
FROM (
    SELECT c.city, f.measured_at, f.pm2_5, f.pm10,
           ROW_NUMBER() OVER (PARTITION BY f.city_id ORDER BY f.measured_at DESC) AS position
    FROM fact_air_quality AS f
    JOIN dim_city AS c ON c.city_id = f.city_id
) AS ranked
WHERE position = 1
ORDER BY pm2_5 DESC;

-- title: Daily average PM2.5, last 7 days
WITH daily AS (
    SELECT c.city,
           date(f.measured_at) AS day,
           COUNT(*) AS hours,
           ROUND(AVG(f.pm2_5), 1) AS avg_pm2_5
    FROM fact_air_quality AS f
    JOIN dim_city AS c ON c.city_id = f.city_id
    WHERE date(f.measured_at) >= date((SELECT MAX(measured_at) FROM fact_air_quality), '-6 days')
    GROUP BY c.city, date(f.measured_at)
)
SELECT day, city, hours, avg_pm2_5,
       CASE
           WHEN avg_pm2_5 <= 30  THEN 'Good'
           WHEN avg_pm2_5 <= 60  THEN 'Satisfactory'
           WHEN avg_pm2_5 <= 90  THEN 'Moderate'
           WHEN avg_pm2_5 <= 120 THEN 'Poor'
           WHEN avg_pm2_5 <= 250 THEN 'Very poor'
           ELSE 'Severe'
       END AS pm2_5_band
FROM daily
ORDER BY day DESC, avg_pm2_5 DESC;

-- title: Cities ranked by PM2.5, last 7 days (1 = most polluted)
SELECT RANK() OVER (ORDER BY AVG(f.pm2_5) DESC) AS pollution_rank,
       c.city,
       ROUND(AVG(f.pm2_5), 1) AS avg_pm2_5,
       ROUND(MAX(f.pm2_5), 1) AS worst_hour_pm2_5
FROM fact_air_quality AS f
JOIN dim_city AS c ON c.city_id = f.city_id
WHERE date(f.measured_at) >= date((SELECT MAX(measured_at) FROM fact_air_quality), '-6 days')
GROUP BY c.city
ORDER BY pollution_rank;

-- title: Five most polluted hours of the day (all cities)
SELECT strftime('%H:00', measured_at) AS hour_of_day,
       ROUND(AVG(pm2_5), 1) AS avg_pm2_5
FROM fact_air_quality
GROUP BY hour_of_day
ORDER BY avg_pm2_5 DESC
LIMIT 5;

-- title: Does wind clear the air?
SELECT CASE
           WHEN w.wind_speed_10m < 5  THEN '1. Calm (under 5 km/h)'
           WHEN w.wind_speed_10m < 15 THEN '2. Breezy (5 to 15 km/h)'
           ELSE '3. Windy (15 km/h or more)'
       END AS wind,
       COUNT(*) AS hours,
       ROUND(AVG(a.pm2_5), 1) AS avg_pm2_5
FROM fact_air_quality AS a
JOIN fact_weather AS w
  ON w.city_id = a.city_id AND w.measured_at = a.measured_at
WHERE a.pm2_5 IS NOT NULL AND w.wind_speed_10m IS NOT NULL
GROUP BY wind
ORDER BY wind;

-- title: Change from the previous day (today is a partial day)
WITH daily AS (
    SELECT city_id, date(measured_at) AS day, ROUND(AVG(pm2_5), 1) AS avg_pm2_5
    FROM fact_air_quality
    GROUP BY city_id, date(measured_at)
),
compared AS (
    SELECT city_id, day, avg_pm2_5,
           ROUND(avg_pm2_5 - LAG(avg_pm2_5) OVER (PARTITION BY city_id ORDER BY day), 1) AS change
    FROM daily
)
SELECT x.day, c.city, x.avg_pm2_5, x.change
FROM compared AS x
JOIN dim_city AS c ON c.city_id = x.city_id
ORDER BY x.day DESC, c.city
LIMIT 12;

-- title: Recent pipeline runs
SELECT run_at, days_requested, air_rows_added, weather_rows_added
FROM pipeline_runs
ORDER BY run_id DESC
LIMIT 5;
