"""Checks on data/cities.csv, the list all three ingest scripts read."""

from pathlib import Path

import pandas as pd
import pytest

CITIES_CSV = Path(__file__).resolve().parent.parent / "data" / "cities.csv"
cities = pd.read_csv(CITIES_CSV)


def test_city_names_are_unique():
    """A repeated city would be fetched twice and double its rows."""
    assert cities["city"].is_unique


def test_no_blanks():
    """A blank coordinate would send a broken request to the weather API, and
    stray spaces would stop a name matching the same city in other tables."""
    assert not cities.isna().any().any()
    assert (cities["city"] == cities["city"].str.strip()).all()


# Rough boxes around each state: (south, north), (west, east)
STATES = {
    "OR": ((41.9, 46.3), (-124.7, -116.4)),
    "ID": ((41.9, 49.1), (-117.3, -111.0)),
}


def test_coordinates_are_in_their_state():
    """A swapped latitude and longitude, or a missing minus sign, would fetch
    real weather for the wrong place with no error."""
    for row in cities.itertuples():
        latitudes, longitudes = STATES[row.state]
        assert latitudes[0] <= row.latitude <= latitudes[1], row.city
        assert longitudes[0] <= row.longitude <= longitudes[1], row.city


def test_time_zones():
    """The wrong zone would put sunrise an hour off, with no error."""
    from zoneinfo import ZoneInfo
    for row in cities.itertuples():
        ZoneInfo(row.timezone)  # raises on a typo
        assert (row.timezone == "America/Boise") == (row.city == "Kuna"), row.city


@pytest.mark.parametrize("name", ["temp_soil_historical", "sun_times"])
def test_every_city_has_every_day(name):
    """A gap would skew that city's averages and frost dates. Every city must also
    cover the same days, so the averages can be compared."""
    data = pd.read_csv(CITIES_CSV.parent / f"{name}.csv", parse_dates=["date"])
    assert not data.isna().any().any()
    assert set(data["city"]) == set(cities["city"])
    first = pd.Timestamp("1940-01-01") if name == "temp_soil_historical" else pd.Timestamp(data["date"].dt.year.min(), 1, 1)
    days = pd.date_range(first, data["date"].max())
    for city, rows in data.groupby("city"):
        assert list(rows["date"]) == list(days), city
