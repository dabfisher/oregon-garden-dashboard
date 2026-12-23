"""Checks on data/cities.csv, the list all three ingest scripts read.

The ingest scripts are not imported here: ingest_sun.py calls its API as soon
as it is imported.
"""

from pathlib import Path

import pandas as pd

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


def test_coordinates_are_in_oregon():
    """A swapped latitude and longitude, or a missing minus sign, would fetch
    real weather for the wrong place with no error."""
    assert cities["latitude"].between(41.9, 46.3).all()
    assert cities["longitude"].between(-124.7, -116.4).all()
