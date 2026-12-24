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


def week_rain(con, city, monday):
    """(inches of rain, how many days have data) for the week, forecast included."""
    return con.execute("""
        SELECT SUM(precipitation), COUNT(precipitation) FROM six_weeks_weather
        WHERE city = ? AND date >= ? AND date < ?
    """, [city, monday, monday + timedelta(days=7)]).fetchone()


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
