"""Checks that the page loads and every callback works for every city.

No network calls: WEB_CONCURRENCY=2 makes app.py skip its startup rebuild,
forecast refresh and scheduler. Run `python scripts/model.py` first.
"""

from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
CITIES = list(pd.read_csv(ROOT / "data" / "cities.csv")["city"])
CHARTS = ["temp-precip-chart", "forecast-chart", "daylight-chart", "temperature-chart",
          "gantt-chart"]


@pytest.fixture(scope="module")
def client(app_folder):
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("WEB_CONCURRENCY", "2")
        patch.chdir(app_folder)  # app.py opens data/weather.db relative to here
        patch.syspath_prepend(str(ROOT))
        from dashboard.app import server
        yield server.test_client()


def run_callbacks(client, city, plants, is_phone=False):
    """Run every callback as the browser would. Returns {component.property: value}."""
    table_rows = [{"Plant": name} for name in plants]
    values = {
        "city-dropdown.id": "city-dropdown",
        "city-dropdown.value": city,
        "selected-plants-store.data": plants,
        "is-phone.data": is_phone,
        "plant-grid.selectedRows": table_rows,
        "clear-button.n_clicks": 1,
        "export-button.n_clicks": 1,
    }
    results = {}
    for callback in client.get("/_dash-dependencies").get_json():
        if callback["clientside_function"]:
            continue  # runs in the browser, not here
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


@pytest.mark.parametrize("is_phone", [False, True])
@pytest.mark.parametrize("city", CITIES)
def test_every_callback_works(client, city, is_phone):
    """An error in one callback leaves a blank panel, and nothing else would
    report it."""
    results = run_callbacks(client, city, ["Tomato", "Broccoli"], is_phone)
    for chart in CHARTS:
        assert results[f"{chart}.figure"].get("data"), f"{chart} is empty for {city}"
    assert "°F" in str(results["today-stats-bar.children"])
    assert len(results["plant-grid.rowData"]) == len(pd.read_csv(ROOT / "data" / "plants.csv"))
    assert results["plant-cards.children"]
    assert "Last 10 years" in str(results["freeze-card.children"])
    assert "9 in 10 years" in str(results["freeze-card.children"])
    assert f"This week in {city}" in str(results["this-week.children"])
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


def test_top_section_before_any_plants_are_picked(client):
    """A first-time visitor must get an answer without picking anything. A
    misspelled name in the starter list would silently drop that plant."""
    from dashboard.callbacks.this_week import COMMON_PLANTS
    names = set(pd.read_csv(ROOT / "data" / "plants.csv")["common_name"])
    assert set(COMMON_PLANTS) <= names
    text = str(run_callbacks(client, "Bend", [])["this-week.children"])
    for part in ["This week in Bend", "Start indoors", "Plant outside", "Sow again", "Plant for fall", "Watering:"]:
        assert part in text


@pytest.mark.parametrize("day", [date(date.today().year, m, 20) for m in (2, 5, 8, 11)])
def test_top_section_in_every_season(client, monkeypatch, day):
    """Run on four dates, because the lists are empty for most of winter."""
    from dashboard import helpers
    monkeypatch.setattr(helpers, "today", lambda: day)
    text = str(run_callbacks(client, "Portland", [])["this-week.children"])
    expected = {2: "Onion", 5: "Tomato", 8: "Lettuce", 11: "Garlic"}[day.month]
    assert expected in text


def test_filters_match_the_grid(client):
    """The filters compare text with the grid's own short labels. If one is
    renamed without the other, the filter would hide every plant."""
    from dashboard.callbacks.plants import filter_plant_grid
    results = run_callbacks(client, "Portland", [])
    rows = results["plant-grid.rowData"]
    assert set(results["growing-season-filter.options"]) == {row["Season"] for row in rows}
    assert set(results["harvest-type-filter.options"]) == {row["Type"] for row in rows}
    model = filter_plant_grid("Cool", "Herb", "🐝")
    assert {column: rule["filter"] for column, rule in model.items()} == {
        "Season": "Cool", "Type": "Herb", "Pollinators": "🐝"}
    assert any(row["Season"] == "Cool" and row["Type"] == "Herb" and "🐝" in row["Pollinators"] for row in rows)


def test_old_forecast_never_poses_as_current(client, monkeypatch):
    """If the weather API is down after a deploy, the app only has the old
    forecast from Git. The charts must be empty, not show old weeks as new."""
    from dashboard import helpers
    monkeypatch.setattr(helpers, "today", lambda: date.today() + timedelta(days=90))
    results = run_callbacks(client, "Portland", [])
    assert not results["temp-precip-chart.figure"].get("data")
    assert not results["forecast-chart.figure"].get("data")


def test_coming_up_covers_the_rest_of_the_week():
    """The lists only cover today. Something that opens tomorrow must still show."""
    from dashboard.callbacks.this_week import coming_up
    def entry(name, start):
        return {"plant": {"common_name": name}, "next_start": start}
    plan = [entry("Kale", date(2026, 3, 15)), entry("Beet", date(2026, 3, 17)), entry("Corn", date(2026, 5, 7))]
    assert coming_up(plan, date(2026, 3, 14)) == "Coming up: Mar 15: Kale; Mar 17: Beet."
    assert coming_up(plan[2:], date(2026, 3, 14)) == "Coming up: May 7: Corn."


def test_watering_line():
    from dashboard.callbacks.this_week import watering_line
    assert "not needed" in watering_line((0.96, 7), date(2026, 7, 13))
    assert "not needed in winter" in watering_line((0.0, 7), date(2026, 1, 15))
    assert "add about 0.7 in" in watering_line((0.3, 7), date(2026, 7, 15))
    assert "not needed" in watering_line((1.2, 7), date(2026, 7, 15))
    # No data must not read as "no rain"
    assert "no rain data" in watering_line((None, 0), date(2026, 7, 15))


def test_small_text_is_readable():
    """4.5 to 1 is the accessibility standard (WCAG AA) for small text."""
    from dashboard.theme import COLORS

    def luminance(color):
        parts = [int(color[i:i + 2], 16) / 255 for i in (1, 3, 5)]
        r, g, b = [p / 12.92 if p <= 0.03928 else ((p + 0.055) / 1.055) ** 2.4 for p in parts]
        return 0.2126 * r + 0.7152 * g + 0.0722 * b

    for text in ["muted", "text", "forest", "terracotta_text", "slate_text"]:
        for background in ["#ffffff", COLORS["bg"], COLORS["panel"]]:
            light, dark = sorted([luminance(COLORS[text]), luminance(background)], reverse=True)
            assert (light + 0.05) / (dark + 0.05) >= 4.5, f"{text} on {background}"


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
