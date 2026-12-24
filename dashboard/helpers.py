# helpers.py
# Database connection and time formatting used by the callbacks

from datetime import date, timedelta

import duckdb

from dashboard.planner import spaces


def get_con():
    return duckdb.connect("data/weather.db", read_only=True)


def today():
    """Today's date, in one place so a test or preview can pretend it's spring."""
    return date.today()


def plant_spaces(con):
    """{name: its space in each planner mode} for every plant, from A to Z."""
    return {name: spaces(*counts) for name, *counts in con.execute("""
        SELECT common_name, ground_per_sq_ft, vertical_per_sq_ft, notes LIKE '%so it pollinates%'
        FROM plants JOIN plant_spacing USING (plant_id) ORDER BY common_name
    """).fetchall()}


def frost(con, city):
    """(safer last spring freeze, average first fall freeze, years counted, falls among
    them with no freeze). The average is None when more than a third of the falls had no
    freeze by December 31: an average over those would be a date that means nothing."""
    safe, fall, years, without = con.execute("""
        SELECT late_spring_frost, avg_first_freeze, years, years_without
        FROM frost_dates JOIN fall_freezes USING (city) WHERE city = ?
    """, [city]).fetchone()
    return safe, None if without * 3 > years else fall, years, without


def state(con, city):
    """'OR' or 'ID'."""
    return con.execute("SELECT state FROM cities WHERE city = ?", [city]).fetchone()[0]


def week_rain(con, city, monday):
    """(inches of rain, how many days have data) for the week, forecast included."""
    return con.execute("""
        SELECT SUM(precipitation), COUNT(precipitation) FROM six_weeks_weather
        WHERE city = ? AND date >= ? AND date < ?
    """, [city, monday, monday + timedelta(days=7)]).fetchone()


def rain_weeks(con, city, today):
    """[(Monday, inches, irrigation status), ...]: the last five full weeks, ending with
    this one. The briefing and the rain chart both use these, so they always agree.

    Only full weeks: a part week always looks dry, so it would say "water" whatever
    the weather. This week counts, because the forecast completes it. The ingest
    pulls 34 past days so there are always five; an old saved forecast can have fewer.
    The start date keeps an old saved forecast from posing as recent weeks."""
    monday = today - timedelta(days=today.weekday())
    return con.execute("""
        SELECT DATE_TRUNC('week', w.date)::DATE AS week_start,
               ANY_VALUE(i.total_rainfall), ANY_VALUE(i.irrigation_status)
        FROM six_weeks_weather w
        JOIN irrigation_tracker i
          ON i.city = w.city AND i.week_start = DATE_TRUNC('week', w.date)
        WHERE w.city = ? AND w.date >= ?
        GROUP BY 1
        HAVING COUNT(w.precipitation) = 7 AND MIN(w.date) <= ?
        ORDER BY 1
    """, [city, monday - timedelta(weeks=4), today]).fetchall()


def time_to_decimal(t):
    """Convert a time/timedelta to decimal hours (e.g. 06:30 → 6.5)."""
    if t is None:
        return None
    if isinstance(t, timedelta):
        return t.total_seconds() / 3600.0
    if hasattr(t, "hour"):
        return t.hour + t.minute / 60.0 + t.second / 3600.0
    return None


def fmt_time(t):
    """Format a time/timedelta as '6:58 AM'."""
    if t is None:
        return "—"
    if isinstance(t, timedelta):
        total = int(t.total_seconds())
        h, remainder = divmod(total, 3600)
        m = remainder // 60
    elif hasattr(t, "hour"):
        h, m = t.hour, t.minute
    else:
        return "—"
    suffix = "AM" if h < 12 else "PM"
    h12 = h % 12 or 12
    return f"{h12}:{m:02d} {suffix}"
