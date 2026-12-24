"""Checks that the ingest scripts refuse partial pulls.

No network calls: every request gets a fake API reply. The scripts write to a
temporary folder, so the tracked CSVs are never touched.
"""

import importlib
import json
import sys
from pathlib import Path

import pandas as pd
import pytest
import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

SCRIPTS = {
    "ingest_forecast": "run_forecast_ingest",
    "ingest_historical": "run_historical_ingest",
    "ingest_sun": "run_sun_ingest",
}
CITIES = pd.read_csv(ROOT / "data" / "cities.csv").set_index("city")
OLD_CSV = "old data\n"

# One day of data holding every field the three scripts read.
FAKE_REPLY = {
    "daily": {
        "time": ["2026-01-01"],
        "temperature_2m_max": [50.0],
        "temperature_2m_min": [40.0],
        "precipitation_sum": [0.1],
        "soil_temperature_0_to_7cm_mean": [45.0],
        "soil_temperature_7_to_28cm_mean": [46.0],
    },
    "results": [{
        "date": "2026-01-01",
        "nautical_twilight_begin": "6:40:36 AM",
        "sunrise": "7:52:04 AM",
        "solar_noon": "12:15:27 PM",
        "sunset": "4:38:50 PM",
        "nautical_twilight_end": "5:50:19 PM",
        "day_length": "8:46:46",
    }],
}


@pytest.fixture(params=SCRIPTS)
def ingest(request, tmp_path, monkeypatch):
    """(run function, CSV path, set of cities whose requests should fail)"""
    failing = set()

    def fake_request(self, method, url, **kwargs):
        city = next(c for c in CITIES.index if str(CITIES.latitude[c]) in url)
        assert f"timezone={CITIES.timezone[city]}&" in url  # Kuna is an hour ahead of the rest
        reply = requests.Response()
        reply.status_code = 500 if city in failing else 200
        reply._content = json.dumps(FAKE_REPLY).encode()
        return reply

    monkeypatch.setattr(requests.Session, "request", fake_request)
    monkeypatch.setattr("time.sleep", lambda seconds: None)  # skip rate-limit waits

    module = importlib.import_module(f"scripts.{request.param}")
    csv = tmp_path / "out.csv"
    csv.write_text(OLD_CSV)
    monkeypatch.setattr(module, "CSV_PATH", str(csv))
    if hasattr(module, "DB_PATH"):
        monkeypatch.setattr(module, "DB_PATH", str(tmp_path / "test.db"))
    return getattr(module, SCRIPTS[request.param]), csv, failing


@pytest.mark.parametrize("missing", ["Portland", "Kuna"])
def test_missing_city_raises_and_keeps_old_csv(ingest, missing):
    """A partial pull would silently drop a city from the dashboard. Portland
    is first in the list and Kuna last, so both ends are covered."""
    run, csv, failing = ingest
    failing.add(missing)
    with pytest.raises(RuntimeError, match=missing):
        run()
    assert csv.read_text() == OLD_CSV


def test_complete_pull_replaces_csv(ingest):
    """Without this, a script that always raised would pass the test above."""
    run, csv, _ = ingest
    run()
    assert set(pd.read_csv(csv)["city"]) == set(CITIES.index)


def test_importing_sun_script_makes_no_requests(monkeypatch):
    """The script used to start its slow pull as soon as it was imported."""
    def no_network(*args, **kwargs):
        raise AssertionError("network call during import")

    monkeypatch.setattr(requests.Session, "request", no_network)
    sys.modules.pop("scripts.ingest_sun", None)
    importlib.import_module("scripts.ingest_sun")
