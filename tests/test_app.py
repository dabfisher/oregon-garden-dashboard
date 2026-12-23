"""Checks that the page loads and every callback works for every city.

No network calls: WEB_CONCURRENCY=2 makes app.py skip its startup rebuild,
forecast refresh and scheduler. Run `python scripts/model.py` first.
"""

import shutil
import sys
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
CITIES = list(pd.read_csv(ROOT / "data" / "cities.csv")["city"])
CHARTS = ["temp-precip-chart", "forecast-chart", "seasonal-chart", "gantt-chart"]


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    """The app, reading a copy of weather.db whose forecast covers today.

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

    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("WEB_CONCURRENCY", "2")
        patch.chdir(folder)  # app.py opens data/weather.db relative to here
        patch.syspath_prepend(str(ROOT))
        from dashboard.app import server
        yield server.test_client()


def run_callbacks(client, city, plants):
    """Run every callback as the browser would. Returns {component.property: value}."""
    table_rows = [{"Plant": name} for name in plants]
    values = {
        "city-dropdown.id": "city-dropdown",
        "city-dropdown.value": city,
        "selected-plants-store.data": plants,
        "plant-table.selected_rows": list(range(len(plants))),
        "plant-table.data": table_rows,
        "clear-button.n_clicks": 1,
        "export-button.n_clicks": 1,
    }
    results = {}
    for callback in client.get("/_dash-dependencies").get_json():
        name = callback["output"]
        outputs = [dict(zip(("id", "property"), o.rsplit(".", 1)))
                   for o in name.strip(".").split("...")]

        def fill(items):
            return [{**i, "value": values.get(f"{i['id']}.{i['property']}")} for i in items]

        reply = client.post("/_dash-update-component", json={
            "output": name,
            "outputs": outputs if name.startswith("..") else outputs[0],
            "inputs": fill(callback["inputs"]),
            "state": fill(callback["state"]),
            "changedPropIds": [f"{i['id']}.{i['property']}" for i in callback["inputs"]],
        })
        assert reply.status_code == 200, f"{name} failed for {city}"
        for component, properties in reply.get_json()["response"].items():
            for prop, value in properties.items():
                results[f"{component}.{prop}"] = value
    return results


def test_page_loads(client):
    """A broken import or layout would take the whole site down."""
    assert client.get("/").status_code == 200
    assert client.get("/_dash-layout").status_code == 200


@pytest.mark.parametrize("city", CITIES)
def test_every_callback_works(client, city):
    """An error in one callback leaves a blank panel, and nothing else would
    report it."""
    results = run_callbacks(client, city, ["Tomato", "Broccoli"])
    for chart in CHARTS:
        assert results[f"{chart}.figure"].get("data"), f"{chart} is empty for {city}"
    assert "°F" in str(results["today-stats-bar.children"])
    assert results["plant-table.data"]
    assert results["plant-cards.children"]
    assert "Tomato" in results["export-download.data"]["content"]


def test_watering_labels():
    """The status is the point of the rain chart. Winter weeks must not ask
    for watering, even dry ones."""
    from dashboard.callbacks.weather import watering_label
    assert watering_label("Irrigation needed", 7) == "Needed"
    assert watering_label("Light irrigation needed", 7) == "Light"
    assert watering_label("No irrigation needed", 7) == "OK ✓"
    for month in (11, 12, 1, 2):
        assert watering_label("Irrigation needed", month) == "Not needed<br>in winter"


def test_header_year_is_current(client):
    """The year was once typed in by hand and would have gone stale."""
    results = run_callbacks(client, CITIES[0], [])
    assert str(date.today().year) in results["header-year.children"]


def test_chart_and_export_show_both_windows(client):
    """Broccoli has a spring and a fall window; losing one would hide half
    of the advice."""
    results = run_callbacks(client, "Portland", ["Broccoli"])
    assert "Spring" in str(results["gantt-chart.figure"])
    assert "Fall" in str(results["gantt-chart.figure"])
    lines = results["export-download.data"]["content"].strip().splitlines()
    assert len(lines) == 3  # header, spring, fall


def test_plant_without_a_window_is_explained(client):
    """A plant that can't ripen in a city must say so, not leave a gap."""
    results = run_callbacks(client, "Astoria", ["Luffa", "Tomato"])
    for reason in ["too short or cool", "choose early varieties and protect"]:
        assert reason in str(results["gantt-chart.figure"]["layout"])
        assert reason in results["export-download.data"]["content"]
