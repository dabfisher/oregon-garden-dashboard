"""Setup shared by the tests that run the app."""

import shutil
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="session")
def app_folder(tmp_path_factory):
    """A folder with a copy of weather.db whose forecast covers today.

    The tracked forecast CSV is old, so without the shift the weather charts
    would be empty and the tests would prove little. Whole weeks keep each
    week_start on a Monday.
    """
    folder = tmp_path_factory.mktemp("app")
    (folder / "data").mkdir()
    db = folder / "data" / "weather.db"
    shutil.copy(ROOT / "data" / "weather.db", db)
    con = duckdb.connect(str(db))
    last = con.execute("SELECT MAX(date)::DATE FROM six_weeks_weather").fetchone()[0]
    weeks = -(-(date.today() + timedelta(days=6) - last).days // 7)
    for table, column in [("six_weeks_weather", "date"), ("irrigation_tracker", "week_start")]:
        con.execute(f"UPDATE {table} SET {column} = {column} + INTERVAL {weeks * 7} DAY")
    con.close()
    return folder
