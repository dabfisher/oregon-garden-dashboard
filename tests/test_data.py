"""Data checks on the DuckDB tables that scripts/model.py builds.

Every check runs three times: on data/weather.db as built today, and on throwaway
copies built for 2027 and 2028 (a leap year), so a new year can't break the
models unnoticed.
Run `python scripts/model.py` first.
"""

import shutil
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from dashboard.planting_status import ACTIVE, OUTSIDE, SOW_AGAIN, TOO_LATE, load_plants, plant_actions  # noqa: E402
CITIES = len(pd.read_csv(ROOT / "data" / "cities.csv"))

# The columns each table is joined, filtered or plotted on.
KEY_COLUMNS = {
    "cities": ["city", "state", "timezone", "latitude", "longitude"],
    "raw_weather": ["city", "date"],
    "temp_soil_historical": ["city", "date"],
    "sun_times": ["city", "date"],
    "plants": ["plant_id", "growing_season", "harvest_type", "planting_pattern"],
    "plant_spacing": ["plant_id", "ground_per_sq_ft", "confidence", "notes"],
    "plant_water": ["plant_id", "water_need", "confidence", "notes"],
    "six_weeks_weather": ["city", "date"],
    "irrigation_tracker": ["city", "week_start"],
    "avg_temp_daily": ["city", "date"],
    "daily_data": ["city", "date"],
    "fall_freezes": ["city", "years", "years_without"],
    "frost_dates": ["city", "late_spring_frost", "early_fall_frost", "avg_first_freeze",
                    "avg_last_freeze_10yr", "avg_first_freeze_10yr"],
    # Dates are checked separately: a plant with no window has empty ones.
    "planting_windows": ["city", "plant_id", "window_type", "status"],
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


@pytest.fixture(scope="module", params=["today", "2027-01-15", "2028-01-15"])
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


PATTERNS = {"one_window", "repeat_sowing", "spring_and_fall", "fall_planted",
            "perennial", "bulb"}


def test_every_plant_has_a_known_pattern(built):
    """model.py picks the rules by pattern, so a typo would match no rule and
    mark the plant as unsuited to every city."""
    con, _ = built
    found = {row[0] for row in con.execute("SELECT DISTINCT planting_pattern FROM plants").fetchall()}
    assert found == PATTERNS


def test_every_plant_and_city_has_a_row(built):
    """A plant missing here vanishes from the chart with no explanation."""
    con, _ = built
    missing = con.execute("""
        SELECT c.city, p.common_name
        FROM plants p CROSS JOIN frost_dates c
        LEFT JOIN planting_windows w ON w.city = c.city AND w.plant_id = p.plant_id
        WHERE w.plant_id IS NULL
    """).fetchall()
    assert missing == []


def test_starter_plants_in_every_city(built):
    """The 20 plants a visitor sees first. Each needs dates in every city, or a plain
    reason why not. Only Astoria lacks any, and OSU calls those two marginal there."""
    from dashboard.almanac import COMMON_PLANTS
    con, _ = built
    found = con.execute("""
        SELECT w.city, p.common_name, BOOL_OR(w.status = 'ok' AND w.outdoor_start IS NOT NULL), ANY_VALUE(w.status)
        FROM planting_windows w JOIN plants p USING (plant_id)
        WHERE list_contains(?, p.common_name) GROUP BY ALL
    """, [COMMON_PLANTS]).fetchall()
    assert len(found) == CITIES * len(COMMON_PLANTS)
    assert {(city, plant, status) for city, plant, ok, status in found if not ok} == {
        ("Astoria", plant, "marginal: choose early varieties and protect") for plant in ("Tomato", "Pepper")}


def test_kuna_keeps_mountain_time(built):
    """Boise's clocks say about 8:10 at sunrise on December 21. Pacific time would say 7:10."""
    con, _ = built
    hour = scalar(con, """SELECT HOUR(sunrise) + MINUTE(sunrise) / 60 FROM daily_data
                          WHERE city = 'Kuna' AND MONTH(date) = 12 AND DAY(date) = 21""")
    assert 8 < hour < 8.5


def test_windows_run_forwards(built):
    """Start indoors, then plant outside, then stop. A backwards window draws
    a bar in the wrong place."""
    con, _ = built
    bad = con.execute("""
        SELECT city, plant_id, window_type FROM planting_windows
        WHERE status = 'ok'
          AND (outdoor_start IS NULL OR last_planting_date IS NULL
               OR outdoor_start >= last_planting_date OR indoor_start >= outdoor_start)
    """).fetchall()
    assert bad == []


def test_plants_without_a_window_have_no_dates(built):
    """'Season too short' next to real dates would contradict itself. Most
    plants must still have a window, or a broken rule could pass as weather."""
    con, _ = built
    assert scalar(con, """
        SELECT COUNT(*) FROM planting_windows
        WHERE status <> 'ok' AND (outdoor_start IS NOT NULL OR last_planting_date IS NOT NULL)
    """) == 0
    # Astoria's cool summers rule out about 1 in 8 plants; other cities far fewer.
    share = scalar(con, """
        SELECT MAX(share) FROM (
            SELECT AVG(CASE WHEN status <> 'ok' THEN 1.0 ELSE 0 END) AS share
            FROM planting_windows GROUP BY city)
    """)
    assert share < 0.2


@pytest.mark.parametrize("pattern", ["spring_and_fall", "fall_planted"])
def test_fall_window_exists(built, pattern):
    """The point of these patterns is the fall planting."""
    con, _ = built
    missing = con.execute("""
        SELECT c.city, p.common_name
        FROM plants p CROSS JOIN frost_dates c
        WHERE p.planting_pattern = ?
          AND NOT EXISTS (
              SELECT 1 FROM planting_windows w
              WHERE w.city = c.city AND w.plant_id = p.plant_id AND w.window_type = 'Fall')
    """, [pattern]).fetchall()
    assert missing == []


def test_one_window_plants_have_exactly_one_row(built):
    """Tomatoes and other slow crops get one planting, never a fall one."""
    con, _ = built
    assert con.execute("""
        SELECT w.city, p.common_name
        FROM planting_windows w JOIN plants p USING (plant_id)
        WHERE p.planting_pattern = 'one_window'
        GROUP BY ALL HAVING COUNT(*) <> 1 OR BOOL_OR(w.window_type NOT IN ('Main', 'None'))
    """).fetchall() == []


def test_only_repeat_sown_plants_have_an_interval(built):
    """'Sow again' with no interval, or on a tomato, would be wrong advice."""
    con, _ = built
    assert con.execute("""
        SELECT common_name FROM plants
        WHERE (planting_pattern = 'repeat_sowing') <> (COALESCE(repeat_every_weeks, 0) > 0)
    """).fetchall() == []


def test_marginal_only_on_the_coast(built):
    """The label comes from OSU's coast column, so it can't apply inland."""
    con, _ = built
    assert con.execute(
        "SELECT DISTINCT city FROM planting_windows WHERE status LIKE 'marginal%'"
    ).fetchall() == [("Astoria",)]


def test_two_windows_never_overlap(built):
    """Overlapping bars hide each other on the chart."""
    con, _ = built
    assert con.execute("""
        SELECT s.city, s.plant_id
        FROM planting_windows s
        JOIN planting_windows f USING (city, plant_id)
        WHERE s.window_type = 'Spring' AND f.window_type = 'Fall'
          AND s.last_planting_date >= f.outdoor_start
    """).fetchall() == []


def test_days_at_risk_of_heat(built):
    """Only the end of spring can be at risk. Planted on those days, the crop must
    mature above its limit, but by no more than 5 degrees."""
    con, _ = built
    rows = con.execute("""
        WITH climate AS (
            SELECT city, date, AVG(avg_max_temp) OVER (
                PARTITION BY city ORDER BY date ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING) AS high
            FROM daily_data
        )
        SELECT w.city, p.common_name, w.window_type, w.outdoor_start <= w.risky_from,
               w.risky_from <= w.last_planting_date, p.max_viable_temp_f,
               (SELECT MAX(high) FROM climate c WHERE c.city = w.city
                 AND c.date <= w.risky_from + CAST(p.days_to_maturity AS INTEGER)),
               (SELECT MAX(high) FROM climate c WHERE c.city = w.city
                 AND c.date < w.last_planting_date + CAST(p.days_to_maturity AS INTEGER))
        FROM planting_windows w JOIN plants p USING (plant_id)
        WHERE w.risky_from IS NOT NULL
    """).fetchall()
    assert len(rows) > 100
    wrong = [r[:2] for r in rows if r[2] != "Spring" or not (r[3] and r[4] and r[6] > r[5] and r[7] <= r[5] + 5)]
    assert wrong == []
    assert ("Kuna", "Lettuce") in [r[:2] for r in rows]


def test_tender_plants_wait_for_the_frost_date(built):
    """plants.csv lists melons and squash as going out a week before the last
    frost, which could kill them. The model must override that."""
    con, _ = built
    assert con.execute("""
        SELECT w.city, p.common_name
        FROM planting_windows w
        JOIN plants p USING (plant_id)
        JOIN frost_dates f USING (city)
        WHERE (p.min_viable_temp_f >= 45 OR p.growing_season = 'Warm Season')
          AND w.outdoor_start < f.late_spring_frost
    """).fetchall() == []


def test_every_plant_has_a_status_all_year(built):
    """The page only ever shows today, so a crash in May would stay hidden in
    December. That happened: 'no repeat interval' was read as NaN."""
    con, _ = built
    names = [r[0] for r in con.execute("SELECT common_name FROM plants").fetchall()]
    for city, frost in con.execute("SELECT city, late_spring_frost FROM frost_dates").fetchall():
        plants = load_plants(con, city, names)
        assert len(plants) == len(names)
        for n in range(0, 365, 3):
            for plant, windows in plants:
                for status, _ in plant_actions(plant, windows, date(frost.year, 1, 1) + timedelta(days=n)):
                    assert status in {*ACTIVE, TOO_LATE, "Marginal", "Season too short or cool"} \
                        or status.startswith("Not yet: starts ")


def test_safer_date_is_after_the_average(built):
    """The card offers a 'safer' date, so it must be later than the average."""
    con, _ = built
    assert con.execute("""
        SELECT city FROM frost_dates
        WHERE late_spring_frost <= avg_last_freeze_10yr
           OR avg_first_freeze_10yr <= late_spring_frost
    """).fetchall() == []


def test_never_plant_warm_crops_outside_before_the_last_frost(built):
    """The most costly wrong advice: one frost kills the plants. Checks every
    warm-season plant, in every city, on every day up to the frost date."""
    con, _ = built
    warm = [r[0] for r in con.execute(
        "SELECT common_name FROM plants WHERE growing_season = 'Warm Season'").fetchall()]
    for city, frost in con.execute("SELECT city, late_spring_frost FROM frost_dates").fetchall():
        plants = load_plants(con, city, warm)
        assert len(plants) == len(warm)
        for n in range((frost - date(frost.year, 1, 1)).days):
            day = date(frost.year, 1, 1) + timedelta(days=n)
            for plant, windows in plants:
                told = {status for status, _ in plant_actions(plant, windows, day)}
                assert not told & {*OUTSIDE, SOW_AGAIN}, f"{plant['common_name']} in {city} on {day}"


def test_dates_land_in_the_build_year(built):
    """Proves the 2027 build really is 2027, and that each city has every day,
    including February 29, 2028. Without it, a build that ignored the date
    would still pass."""
    con, year = built
    if year is None:
        pytest.skip("today's database may have been built last year")
    assert con.execute(
        "SELECT DISTINCT YEAR(date) FROM daily_data"
    ).fetchall() == [(year,)]
    assert scalar(con, "SELECT COUNT(*) FROM daily_data") == CITIES * (366 if year % 4 == 0 else 365)
    assert con.execute(
        "SELECT DISTINCT YEAR(outdoor_start) FROM planting_windows WHERE status = 'ok'"
    ).fetchall() == [(year,)]


# The Sundays the clocks change
CLOCK_CHANGES = {2027: ("03-14", "11-07"), 2028: ("03-12", "11-05")}


def test_sun_times_follow_the_years_own_clock_changes(built):
    """Sun times are stored for 2026, when the clocks changed on March 8 and
    November 1. Reusing them as they are put other years an hour off for days."""
    con, year = built
    if year is None:
        pytest.skip("the dates below are for 2027 and 2028")
    spring, fall = (date.fromisoformat(f"{year}-{d}") for d in CLOCK_CHANGES[year])

    def hour_shift(change):
        """Minutes sunrise and sunset move, from the day before to the day after."""
        return con.execute("""
            SELECT DATE_DIFF('minute', b.sunrise, a.sunrise), DATE_DIFF('minute', b.sunset, a.sunset)
            FROM daily_data b JOIN daily_data a USING (city)
            WHERE b.date = ? AND a.date = ?
        """, [change - timedelta(days=1), change + timedelta(days=1)]).fetchall()

    for sunrise, sunset in hour_shift(spring):
        assert 50 <= sunrise <= 65 and 55 <= sunset <= 70
    for sunrise, sunset in hour_shift(fall):
        assert -65 <= sunrise <= -50 and -70 <= sunset <= -55
    # No other day jumps
    jumps = con.execute("""
        SELECT DISTINCT date FROM (
            SELECT date, ABS(DATE_DIFF('minute', LAG(sunrise) OVER (PARTITION BY city ORDER BY date), sunrise)) AS moved
            FROM daily_data) WHERE moved > 10 ORDER BY date
    """).fetchall()
    assert jumps == [(spring,), (fall,)]
