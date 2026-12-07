-- Kenya City Weather Pipeline -- the three business questions.
-- Read-only: run against the star schema after at least one pipeline run.
-- All three join fact_daily_weather to dim_city (town name) and/or dim_date
-- (season, calendar attributes), so they inherit the schema's own definitions
-- instead of hard-coding them again.

-- ---------------------------------------------------------------------------
-- 1. Wettest town in each month
--    "Wettest" = highest total precipitation for that town in that month.
--    date_trunc('month') keeps the month as a real date (sortable, printable);
--    ties break on town name so the answer is stable between runs.
-- ---------------------------------------------------------------------------
WITH monthly_rain AS (
    SELECT date_trunc('month', f.weather_date)::date AS month,
           c.name                                    AS town,
           round(sum(f.precipitation), 1)            AS total_precipitation_mm,
           count(*) FILTER (WHERE f.is_rainy_day)    AS rainy_days
      FROM fact_daily_weather f
      JOIN dim_city c USING (city_id)
     GROUP BY 1, 2
)
SELECT month,
       town,
       total_precipitation_mm,
       rainy_days
  FROM (
        SELECT DISTINCT ON (month) month, town, total_precipitation_mm, rainy_days
          FROM monthly_rain
         ORDER BY month, total_precipitation_mm DESC, town
       ) wettest
 ORDER BY month;


-- ---------------------------------------------------------------------------
-- 2. Rainy days per town in the long rains (Mar-May) and short rains (Oct-Dec)
--    The season comes from dim_date, which transform.season_for() fills, so
--    the definition lives in one place. The share makes towns comparable even
--    though the two seasons have different lengths.
-- ---------------------------------------------------------------------------
SELECT c.name AS town,
       count(*) FILTER (WHERE d.season = 'Long rains')  AS long_rains_days,
       count(*) FILTER (WHERE d.season = 'Long rains'
                          AND f.is_rainy_day)           AS long_rains_rainy_days,
       count(*) FILTER (WHERE d.season = 'Short rains') AS short_rains_days,
       count(*) FILTER (WHERE d.season = 'Short rains'
                          AND f.is_rainy_day)           AS short_rains_rainy_days,
       round(
           100.0 * count(*) FILTER (WHERE d.season = 'Long rains'
                                      AND f.is_rainy_day)
           / nullif(count(*) FILTER (WHERE d.season = 'Long rains'), 0)::numeric,
           1
       )                                                AS long_rains_rain_share_pct,
       round(
           100.0 * count(*) FILTER (WHERE d.season = 'Short rains'
                                      AND f.is_rainy_day)
           / nullif(count(*) FILTER (WHERE d.season = 'Short rains'), 0)::numeric,
           1
       )                                                AS short_rains_rain_share_pct
  FROM fact_daily_weather f
  JOIN dim_city c USING (city_id)
  JOIN dim_date d ON d.date = f.weather_date
 WHERE d.season IN ('Long rains', 'Short rains')
 GROUP BY c.name
 ORDER BY c.name;


-- ---------------------------------------------------------------------------
-- 3. Hottest and coldest day for each town
--    Hottest = highest temp_max, coldest = lowest temp_min in the fact table.
--    row_number() with a date tiebreak picks exactly one day per town even
--    when two days share the same extreme. swing_c is the range the town saw.
-- ---------------------------------------------------------------------------
WITH extremes AS (
    SELECT f.city_id,
           f.weather_date,
           f.temp_max,
           f.temp_min,
           row_number() OVER (
               PARTITION BY f.city_id ORDER BY f.temp_max DESC, f.weather_date
           ) AS hottest_rank,
           row_number() OVER (
               PARTITION BY f.city_id ORDER BY f.temp_min ASC, f.weather_date
           ) AS coldest_rank
      FROM fact_daily_weather f
)
SELECT c.name                                AS town,
       hot.weather_date                       AS hottest_date,
       hot.temp_max                           AS hottest_max_c,
       cold.weather_date                      AS coldest_date,
       cold.temp_min                          AS coldest_min_c,
       round(hot.temp_max - cold.temp_min, 1) AS swing_c
  FROM extremes hot
  JOIN extremes cold
    ON cold.city_id = hot.city_id
   AND cold.coldest_rank = 1
  JOIN dim_city c ON c.city_id = hot.city_id
 WHERE hot.hottest_rank = 1
 ORDER BY c.name;
