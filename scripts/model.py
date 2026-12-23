# model.py
# Loads weather data into DuckDB and builds analytical models

import os
import sys
from datetime import date
import duckdb
import pandas as pd

# ── Paths (always relative to this file, not the working directory) ──────────
_HERE    = os.path.dirname(os.path.abspath(__file__))
_ROOT    = os.path.dirname(_HERE)           # project root (one level up from scripts/)
DB_PATH  = os.path.join(_ROOT, "data", "weather.db")

CSV_WEATHER     = os.path.join(_ROOT, "data", "weather_raw.csv")
CSV_HISTORICAL  = os.path.join(_ROOT, "data", "temp_soil_historical.csv")
CSV_SUN         = os.path.join(_ROOT, "data", "sun_times.csv")
CSV_PLANTS      = os.path.join(_ROOT, "data", "plants.csv")

# Build for today, or for a date given on the command line:
#   python scripts/model.py 2027-01-15
# fromisoformat raises on a bad date, so a typo can't build the wrong year.
BUILD_DATE = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else date.today()

# Connect to database
con = duckdb.connect(DB_PATH)
con.execute(f"SET VARIABLE build_date = DATE '{BUILD_DATE}'")

# ── Raw forecast weather ──────────────────────────────────────────────────────
con.execute(f"""
    CREATE OR REPLACE TABLE raw_weather AS
    SELECT * FROM read_csv_auto('{CSV_WEATHER}')
""")

# ── Historical air + soil temps ───────────────────────────────────────────────
con.execute(f"""
    CREATE OR REPLACE TABLE temp_soil_historical AS
    SELECT * FROM read_csv_auto('{CSV_HISTORICAL}')
""")

# ── Sun times ─────────────────────────────────────────────────────────────────
# sunrisesunset.io returns dates as M/D/YYYY and times as "6:45:32 AM"
# Parse to proper DATE and TIME types so joins and app queries work correctly
con.execute(f"""
    CREATE OR REPLACE TABLE sun_times AS
    SELECT
        city,
        date::DATE               AS date,
        sunrise::TIME            AS sunrise,
        sunset::TIME             AS sunset,
        morning_twilight::TIME   AS morning_twilight,
        evening_twilight::TIME   AS evening_twilight,
        solar_noon::TIME         AS solar_noon,
        day_length
    FROM read_csv_auto('{CSV_SUN}')
""")

# ── Plants ────────────────────────────────────────────────────────────────────
con.execute(f"""
    CREATE OR REPLACE TABLE plants AS
    SELECT * FROM read_csv_auto('{CSV_PLANTS}')
""")

# ── 6-week weather (forecast + recent history) ────────────────────────────────
con.execute("""
    CREATE OR REPLACE TABLE six_weeks_weather AS
    SELECT
        city,
        date,
        ROUND((temp_max + temp_min) / 2, 1) AS temp_avg,
        temp_max,
        temp_min,
        precipitation
    FROM raw_weather
""")

# ── Irrigation tracker ────────────────────────────────────────────────────────
con.execute("""
    CREATE OR REPLACE TABLE irrigation_tracker AS
    WITH weekly_rain AS (
        SELECT
            city,
            DATE_TRUNC('week', date::DATE) AS week_start,
            ROUND(SUM(precipitation), 3)   AS total_rainfall,
            1.0                             AS rainfall_needed
        FROM six_weeks_weather
        GROUP BY city, DATE_TRUNC('week', date::DATE)
    )
    SELECT
        city,
        week_start,
        total_rainfall,
        rainfall_needed,
        ROUND(total_rainfall - rainfall_needed, 3) AS surplus_deficit,
        CASE
            WHEN total_rainfall >= rainfall_needed THEN 'No irrigation needed'
            WHEN total_rainfall >= 0.5             THEN 'Light irrigation needed'
            ELSE                                        'Irrigation needed'
        END AS irrigation_status
    FROM weekly_rain
    ORDER BY city, week_start
""")

# ── Average freeze dates (all-time + rolling windows) ────────────────────────
con.execute("""
    CREATE OR REPLACE TABLE avg_freeze_dates AS
    WITH max_freeze_date AS (
        SELECT
            city,
            YEAR(date) AS year,
            MAX(date)  AS last_freeze
        FROM temp_soil_historical
        WHERE MONTH(date) <= 6
          AND temp_min <= 32
        GROUP BY city, YEAR(date)
    ),
    min_freeze_date AS (
        SELECT
            city,
            YEAR(date) AS year,
            MIN(date)  AS first_freeze
        FROM temp_soil_historical
        WHERE MONTH(date) > 6
          AND temp_min <= 32
        GROUP BY city, YEAR(date)
    ),
    freeze_by_year AS (
        SELECT
            mx.city, mx.year,
            mx.last_freeze, mn.first_freeze
        FROM max_freeze_date mx
        JOIN min_freeze_date mn
          ON mx.city = mn.city AND mx.year = mn.year
    )
    SELECT
        city,
        MAKE_DATE(YEAR(getvariable('build_date')), 1, 1)
            + CAST(ROUND(AVG(DAYOFYEAR(last_freeze))) - 1 AS INTEGER)
            AS avg_last_freeze_all_time,
        MAKE_DATE(YEAR(getvariable('build_date')), 1, 1)
            + CAST(ROUND(AVG(CASE WHEN year >= YEAR(getvariable('build_date')) - 10
                                  THEN DAYOFYEAR(last_freeze) END)) - 1 AS INTEGER)
            AS avg_last_freeze_ten_years,
        MAKE_DATE(YEAR(getvariable('build_date')), 1, 1)
            + CAST(ROUND(AVG(CASE WHEN year >= YEAR(getvariable('build_date')) - 5
                                  THEN DAYOFYEAR(last_freeze) END)) - 1 AS INTEGER)
            AS avg_last_freeze_five_years,
        MAKE_DATE(YEAR(getvariable('build_date')), 1, 1)
            + CAST(ROUND(AVG(DAYOFYEAR(first_freeze))) - 1 AS INTEGER)
            AS avg_first_freeze_all_time,
        MAKE_DATE(YEAR(getvariable('build_date')), 1, 1)
            + CAST(ROUND(AVG(CASE WHEN year >= YEAR(getvariable('build_date')) - 10
                                  THEN DAYOFYEAR(first_freeze) END)) - 1 AS INTEGER)
            AS avg_first_freeze_ten_years,
        MAKE_DATE(YEAR(getvariable('build_date')), 1, 1)
            + CAST(ROUND(AVG(CASE WHEN year >= YEAR(getvariable('build_date')) - 5
                                  THEN DAYOFYEAR(first_freeze) END)) - 1 AS INTEGER)
            AS avg_first_freeze_five_years
    FROM freeze_by_year
    GROUP BY city
    ORDER BY city
""")

# ── Daily historical averages (avg air + soil temp per calendar day) ──────────
# Grouped by month and day, so March 1 is always compared with March 1. February
# 29 is averaged over past leap years, and kept only when the build year has one.
con.execute("""
    CREATE OR REPLACE TABLE avg_temp_daily AS
    SELECT
        city,
        MAKE_DATE(YEAR(getvariable('build_date')), MONTH(date), DAY(date)) AS date,
        AVG(temp_min)            AS avg_min_temp,
        AVG(temp_max)            AS avg_max_temp,
        AVG(soil_temp_0_7cm)     AS avg_shallow_soil_temp,
        AVG(soil_temp_7_to_28cm) AS avg_deep_soil_temp
    FROM temp_soil_historical
    WHERE NOT (MONTH(date) = 2 AND DAY(date) = 29)
       OR DAY(LAST_DAY(MAKE_DATE(YEAR(getvariable('build_date')), 2, 1))) = 29
    GROUP BY city, MONTH(date), DAY(date)
    ORDER BY city, date
""")

# ── Daily data: join sun times with historical temp averages ──────────────────
# One stored year of sun times works for any year, because the sun itself barely
# changes from year to year. The clock does: daylight saving starts and ends on
# different dates. So move each time to the build year in UTC, then read it back
# as Pacific time, which applies that year's daylight saving dates.
con.execute("""
    CREATE OR REPLACE TEMP MACRO in_build_year(d, t) AS CAST(
        (
            ((d + t) AT TIME ZONE 'America/Los_Angeles') AT TIME ZONE 'UTC'
            + TO_YEARS(CAST(YEAR(getvariable('build_date')) - YEAR(d) AS INTEGER))
        ) AT TIME ZONE 'UTC' AT TIME ZONE 'America/Los_Angeles'
    AS TIME)
""")
con.execute("""
    CREATE OR REPLACE TABLE daily_data AS
    SELECT
        tsh.date,
        tsh.city,
        in_build_year(sun.date, sun.morning_twilight) AS morning_twilight,
        in_build_year(sun.date, sun.sunrise)          AS sunrise,
        in_build_year(sun.date, sun.solar_noon)       AS solar_noon,
        in_build_year(sun.date, sun.sunset)           AS sunset,
        in_build_year(sun.date, sun.evening_twilight) AS evening_twilight,
        sun.day_length,
        tsh.avg_min_temp,
        tsh.avg_max_temp,
        tsh.avg_shallow_soil_temp,
        tsh.avg_deep_soil_temp
    FROM avg_temp_daily AS tsh
    JOIN sun_times AS sun
      ON sun.city = tsh.city
     AND MONTH(sun.date) = MONTH(tsh.date)
     -- February 29 uses February 28's sun times, which are within 2 minutes
     AND DAY(sun.date) = CASE WHEN MONTH(tsh.date) = 2 THEN LEAST(DAY(tsh.date), 28)
                              ELSE DAY(tsh.date) END
""")

# ── Frost dates for planting ──────────────────────────────────────────────────
# From the last 30 full years. A year is full once it has December 31, because a
# half-finished year would look as if it had no late frost.
# late_spring_frost: in 9 of 10 years, the last freeze has passed by this date.
# early_fall_frost:  in 9 of 10 years, the first freeze comes after this date.
# A year with no freeze counts as Jan 1 in spring and Dec 31 in fall.
con.execute("""
    CREATE OR REPLACE TABLE frost_dates AS
    WITH by_year AS (
        SELECT
            city,
            YEAR(date) AS year,
            COALESCE(MAX(CASE WHEN MONTH(date) <= 6 AND temp_min <= 32
                              THEN DAYOFYEAR(date) END), 1)   AS last_freeze,
            COALESCE(MIN(CASE WHEN MONTH(date) > 6 AND temp_min <= 32
                              THEN DAYOFYEAR(date) END), 365) AS first_freeze
        FROM temp_soil_historical
        WHERE YEAR(date) < YEAR(getvariable('build_date'))
        GROUP BY city, YEAR(date)
        HAVING MAX(date) = MAKE_DATE(YEAR(date), 12, 31)
    ),
    recent AS (
        SELECT * FROM by_year
        QUALIFY ROW_NUMBER() OVER (PARTITION BY city ORDER BY year DESC) <= 30
    ),
    days AS (
        SELECT
            city,
            CAST(ROUND(QUANTILE_CONT(last_freeze, 0.9)) AS INTEGER)  AS late_spring,
            CAST(ROUND(QUANTILE_CONT(first_freeze, 0.1)) AS INTEGER) AS early_fall,
            CAST(ROUND(AVG(first_freeze)) AS INTEGER)                AS avg_fall
        FROM recent
        GROUP BY city
    )
    SELECT
        city,
        MAKE_DATE(YEAR(getvariable('build_date')), 1, 1) + late_spring - 1 AS late_spring_frost,
        MAKE_DATE(YEAR(getvariable('build_date')), 1, 1) + early_fall - 1  AS early_fall_frost,
        MAKE_DATE(YEAR(getvariable('build_date')), 1, 1) + avg_fall - 1    AS avg_first_freeze
    FROM days
    ORDER BY city
""")

# ── Planting windows ──────────────────────────────────────────────────────────
# One row per city, plant and window. The rules and their sources are in
# docs/PLANTING_RULES.md; change both together.
# A plant with no workable window keeps one row, with empty dates and the reason
# in status, so it can't silently vanish from the page.
# Replaced by planting_windows; clears it from databases built before the change
con.execute("DROP TABLE IF EXISTS planting_gantt")
con.execute("""
    CREATE OR REPLACE TABLE planting_windows AS
    WITH climate AS (
        SELECT
            city,
            date,
            avg_shallow_soil_temp AS soil,
            -- 7-day average, so one warm day can't open or close a window
            AVG(avg_max_temp) OVER (
                PARTITION BY city ORDER BY date
                ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING
            ) AS high
        FROM daily_data
    ),
    plant_city AS (
        SELECT
            f.*,
            p.plant_id,
            p.planting_pattern,
            p.growing_season,
            p.ideal_temp_min_f,
            p.max_viable_temp_f,
            p.osu_coast_warm_crop,
            p.repeat_every_weeks,
            CAST(p.days_to_maturity AS INTEGER) AS days_to_maturity,
            -- Halfway from survivable to ideal, but never below 45 or above 60
            LEAST(60, GREATEST(45, (p.min_viable_temp_f + p.ideal_temp_min_f) / 2)) AS start_soil,
            -- Warm-season and frost-tender plants never go out before the frost date
            CASE WHEN p.growing_season = 'Warm Season' OR p.min_viable_temp_f >= 45 THEN 0
                 ELSE CAST(GREATEST(p.weeks_before_frost, 0) * 7 AS INTEGER)
            END AS days_before_frost,
            -- 365+ days to maturity: bought as a crown or bare root, not started indoors
            CASE WHEN p.days_to_maturity >= 365 THEN 0
                 ELSE CAST(p.weeks_indoor_before_transplant * 7 AS INTEGER)
            END AS days_indoors,
            p.planting_pattern = 'fall_planted'
                OR (p.planting_pattern = 'bulb' AND p.growing_season = 'Cool Season')
                AS planted_in_fall
        FROM plants p
        CROSS JOIN frost_dates f
    ),
    first_day AS (
        SELECT p.city, p.plant_id, MIN(c.date) AS outdoor_start
        FROM plant_city p
        JOIN climate c
          ON c.city = p.city
         AND c.date >= p.late_spring_frost - p.days_before_frost
         AND c.soil >= p.start_soil
        GROUP BY p.city, p.plant_id
    ),
    limits AS (
        SELECT
            p.city,
            p.plant_id,
            MIN(CASE WHEN c.high > p.max_viable_temp_f THEN c.date END)  AS heat_starts,
            MAX(CASE WHEN c.high > p.max_viable_temp_f THEN c.date END)  AS heat_ends,
            MAX(CASE WHEN c.high >= p.ideal_temp_min_f THEN c.date END)  AS last_warm_day,
            MIN(CASE WHEN MONTH(c.date) >= 9 AND c.soil <= 55 THEN c.date END) AS soil_cools,
            MIN(CASE WHEN MONTH(c.date) >= 9 AND c.soil <= 40 THEN c.date END) AS soil_cold
        FROM plant_city p
        JOIN climate c ON c.city = p.city
        GROUP BY p.city, p.plant_id
    ),
    -- Last planting: mature before cold, plus 2 weeks for slower fall growth
    last_day AS (
        SELECT
            p.*,
            f.outdoor_start,
            l.heat_starts,
            l.heat_ends,
            l.soil_cools,
            l.soil_cold,
            CASE WHEN p.growing_season = 'Warm Season'
                 -- LEAST skips NULL, so a city that never gets warm needs its own check
                 THEN CASE WHEN l.last_warm_day IS NOT NULL
                           THEN LEAST(p.early_fall_frost, l.last_warm_day) END
                 ELSE p.avg_first_freeze
            END - p.days_to_maturity - 14 AS last_good_day
        FROM plant_city p
        LEFT JOIN first_day f USING (city, plant_id)
        LEFT JOIN limits l USING (city, plant_id)
    ),
    -- Fall crops mature after the heat; the window is at most 8 weeks long
    fall_start AS (
        SELECT
            *,
            GREATEST(
                outdoor_start,
                last_good_day - 55,
                COALESCE(heat_ends + 1 - days_to_maturity, outdoor_start)
            ) AS fall_opens
        FROM last_day
    ),
    windows AS (
        SELECT city, plant_id, days_indoors, repeat_every_weeks,
               'Main' AS window_type, outdoor_start, last_good_day AS last_planting_date
        FROM fall_start
        WHERE NOT planted_in_fall
          AND planting_pattern IN ('one_window', 'repeat_sowing', 'bulb')
        UNION ALL
        SELECT city, plant_id, days_indoors, repeat_every_weeks,
               'Spring', outdoor_start,
               LEAST(COALESCE(heat_starts - days_to_maturity, fall_opens - 1), fall_opens - 1)
        FROM fall_start
        WHERE planting_pattern = 'spring_and_fall'
        UNION ALL
        SELECT city, plant_id, days_indoors, repeat_every_weeks,
               'Fall', fall_opens, last_good_day
        FROM fall_start
        WHERE planting_pattern = 'spring_and_fall'
        UNION ALL
        SELECT city, plant_id, days_indoors, repeat_every_weeks,
               'Fall', soil_cools,
               LEAST(COALESCE(soil_cold, MAKE_DATE(YEAR(getvariable('build_date')), 12, 15)),
                     MAKE_DATE(YEAR(getvariable('build_date')), 12, 15))
        FROM fall_start
        WHERE planted_in_fall
        UNION ALL
        SELECT city, plant_id, days_indoors, repeat_every_weeks,
               'Spring', outdoor_start, outdoor_start + 55
        FROM fall_start
        WHERE planting_pattern = 'perennial'
    ),
    usable AS (
        SELECT
            city,
            plant_id,
            window_type,
            CASE WHEN days_indoors > 0 THEN outdoor_start - days_indoors END AS indoor_start,
            outdoor_start,
            last_planting_date,
            CAST(repeat_every_weeks AS INTEGER) AS repeat_every_weeks,
            'ok' AS status
        FROM windows
        WHERE last_planting_date - outdoor_start >= 7  -- under a week isn't a usable window
    )
    SELECT * FROM usable
    UNION ALL
    -- OSU lists some warm crops for the coast that our numbers rule out there,
    -- so say "marginal" instead of contradicting it. Astoria is our only coast city.
    SELECT city, plant_id, 'None', NULL, NULL, NULL, NULL,
           CASE WHEN city = 'Astoria' AND osu_coast_warm_crop
                THEN 'marginal: choose early varieties and protect'
                ELSE 'season too short or cool' END
    FROM plant_city
    WHERE NOT EXISTS (
        SELECT 1 FROM usable u
        WHERE u.city = plant_city.city AND u.plant_id = plant_city.plant_id
    )
    ORDER BY city, plant_id, outdoor_start
""")

con.close()

# ── Verify ────────────────────────────────────────────────────────────────────
con2 = duckdb.connect(DB_PATH, read_only=True)
for table in ['six_weeks_weather', 'irrigation_tracker', 'sun_times', 'daily_data',
              'avg_freeze_dates', 'frost_dates', 'planting_windows', 'plants']:
    n = con2.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    print(f"  {table}: {n} rows")
con2.close()
print("model.py complete")
