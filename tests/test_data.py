"""Data checks on the DuckDB tables that scripts/model.py builds.

Every check runs twice: on data/weather.db as built today, and on a throwaway
copy built for 2027, so a new year can't break the models unnoticed.
Run `python scripts/model.py` first.
"""

import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
CITIES = len(pd.read_csv(ROOT / "data" / "cities.csv"))

# The columns each table is joined, filtered or plotted on.
KEY_COLUMNS = {
    "raw_weather": ["city", "date"],
    "temp_soil_historical": ["city", "date"],
    "sun_times": ["city", "date"],
    "plants": ["plant_id", "growing_season", "harvest_type"],
    "six_weeks_weather": ["city", "date"],
    "irrigation_tracker": ["city", "week_start"],
    "avg_freeze_dates": ["city", "avg_last_freeze_all_time"],
    "avg_temp_daily": ["city", "date"],
    "daily_data": ["city", "date"],
    "planting_gantt": ["city", "growing_season", "harvest_type",
                       "planting_start", "outdoor_start", "planting_end"],
}
CITY_TABLES = [t for t, columns in KEY_COLUMNS.items() if "city" in columns]


def build_for(build_date, folder):
    """Build a separate database; model.py finds data/ relative to itself."""
    (folder / "scripts").mkdir()
    (folder / "data").mkdir()
    shutil.copy(ROOT / "scripts" / "model.py", folder / "scripts")
    for csv in (ROOT / "data").glob("*.csv"):
        shutil.copy(csv, folder / "data")
    subprocess.run(
        [sys.executable, str(folder / "scripts" / "model.py"), build_date],
        check=True,
    )
    return folder / "data" / "weather.db"


@pytest.fixture(scope="module", params=["today", "2027-01-15"])
def built(request, tmp_path_factory):
    """(connection, expected year); expected year is None for today's build."""
    if request.param == "today":
        path, year = ROOT / "data" / "weather.db", None
    else:
        path = build_for(request.param, tmp_path_factory.mktemp("build"))
        year = date.fromisoformat(request.param).year
    con = duckdb.connect(str(path), read_only=True)
    yield con, year
    con.close()


def scalar(con, sql):
    return con.execute(sql).fetchone()[0]


def test_every_table_is_checked(built):
    """A new table in model.py must be added to KEY_COLUMNS, or it would
    ship without any checks."""
    con, _ = built
    tables = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
    assert tables == set(KEY_COLUMNS)


@pytest.mark.parametrize("table", KEY_COLUMNS)
def test_table_has_rows(built, table):
    """An empty CSV or a join that matches nothing still 'succeeds' in SQL,
    but leaves a blank chart."""
    con, _ = built
    assert scalar(con, f"SELECT COUNT(*) FROM {table}") > 0


@pytest.mark.parametrize("table", CITY_TABLES)
def test_exactly_the_listed_cities(built, table):
    """Catches a city lost in a partial API pull or dropped by a join, and a
    misspelled name that would count as an extra city."""
    con, _ = built
    assert scalar(con, f"SELECT COUNT(DISTINCT city) FROM {table}") == CITIES


@pytest.mark.parametrize("table", KEY_COLUMNS)
def test_no_nulls_in_key_columns(built, table):
    """Rows with a null key silently vanish from joins and filters, so totals
    would be wrong with no error."""
    con, _ = built
    for column in KEY_COLUMNS[table]:
        nulls = scalar(con, f"SELECT COUNT(*) FROM {table} WHERE {column} IS NULL")
        assert nulls == 0, f"{table}.{column} has {nulls} nulls"


@pytest.mark.parametrize("table", ["daily_data", "six_weeks_weather"])
def test_one_row_per_city_and_date(built, table):
    """A duplicate day double-counts rain in the irrigation totals and draws
    chart lines twice. Leap days caused this in daily_data before."""
    con, _ = built
    duplicates = con.execute(
        f"SELECT city, date FROM {table} GROUP BY city, date HAVING COUNT(*) > 1"
    ).fetchall()
    assert duplicates == []


def test_planting_gantt_has_every_row(built):
    """Each city x 7 season/harvest groups (42 rows for 6 cities).
    Fewer means a group never found a start date, so its bar would be missing
    from the planting chart."""
    con, _ = built
    assert scalar(con, "SELECT COUNT(*) FROM planting_gantt") == CITIES * 7


def test_dates_land_in_the_build_year(built):
    """Proves the 2027 build really is 2027, and that each city has all 365
    days. Without it, a build that ignored the date would still pass."""
    con, year = built
    if year is None:
        pytest.skip("today's database may have been built last year")
    assert con.execute(
        "SELECT DISTINCT YEAR(date) FROM daily_data"
    ).fetchall() == [(year,)]
    assert scalar(con, "SELECT COUNT(*) FROM daily_data") == CITIES * 365
    assert con.execute(
        "SELECT DISTINCT YEAR(outdoor_start) FROM planting_gantt"
    ).fetchall() == [(year,)]
