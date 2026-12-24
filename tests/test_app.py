"""Checks that the page loads and every callback works for every city.

Calls the app the way a browser would. Run `python scripts/model.py` first.
"""

import re
from datetime import date, timedelta
from io import StringIO
from pathlib import Path

import duckdb
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
CITIES = pd.read_csv(ROOT / "data" / "cities.csv")["city"].tolist()
GUIDE = "/guides/raised-beds-vs-in-ground"


@pytest.fixture(scope="module")
def client(app_folder):
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("WEB_CONCURRENCY", "2")
        patch.chdir(app_folder)  # app.py opens data/weather.db relative to here
        patch.syspath_prepend(str(ROOT))
        from dashboard.app import server
        yield server.test_client()


def run_callbacks(client, city, plants, is_phone=False, only=None, unit="F"):
    """Run every callback as the browser would, or only the one that fills `only`.
    Returns {component.property: value}."""
    values = {
        "opened.data": {"path": "/", "address": "https://example.org/"},
        "city-store.data": city,
        "bed-store.data": [{"id": "1", "name": "Bed 1", "width": 4, "length": 8, "mode": "out", "counts": {}}],
        "city-dropdown.value": city,
        "selected-plants-store.data": plants,
        "is-phone.data": is_phone,
        "unit-store.data": unit,
        "plant-grid.selectedRows": [{"Plant": name} for name in plants],
        "select-vegetables.n_clicks": 1,
        "select-edibles.n_clicks": 1,
        "clear-button.n_clicks": 1,
        "export-button.n_clicks": 1,
    }
    results = {}
    for callback in client.get("/_dash-dependencies").get_json():
        if callback["clientside_function"]:
            continue  # runs in the browser, not here
        if "ALL" in str(callback) or "add-plant" in str(callback) or "guide-text" in str(callback):
            continue  # the Planner tab and the guides, tested on their own
        name = callback["output"]
        if only and only not in name:
            continue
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


def open_tab(client, path="/", **opened):
    """The page and the plan the server builds for an address. A plan with one bed that
    hasn't been named comes back the way version 4 saved it, as most tests give it."""
    outputs = [("page", "children"), ("city-store", "data"), ("selected-plants-store", "data"), ("bed-store", "data"), ("counts-reset", "data"), ("unit-store", "data")]
    reply = client.post("/_dash-update-component", json={
        "output": f"..{'...'.join('.'.join(o) for o in outputs)}..",
        "outputs": [{"id": id, "property": prop} for id, prop in outputs],
        "inputs": [{"id": "opened", "property": "data", "value": {"path": path, **opened}}],
        "state": [{"id": "is-phone", "property": "data", "value": False}],
        "changedPropIds": ["opened.data"],
    })
    assert reply.status_code == 200
    made = reply.get_json()["response"]
    plan = {name: made.get(store, {}).get("data") for name, store in [
        ("city", "city-store"), ("plants", "selected-plants-store"), ("beds", "bed-store"), ("unit", "unit-store")]}
    beds = [{key: value for key, value in bed.items() if key != "id"} for bed in plan.pop("beds") or []]
    if len(beds) == 1 and beds[0]["name"] == "Bed 1":
        del beds[0]["name"]
        return made["page"]["children"], {**plan, "bed": beds[0]}
    return made["page"]["children"], {**plan, "beds": beds}


def tab(client, path="/"):
    return open_tab(client, path)[0]


def find(node, id):
    """The properties of the component with this id, or None."""
    if isinstance(node, list):
        return next(filter(None, (find(n, id) for n in node)), None)
    if isinstance(node, dict):
        props = node.get("props", {})
        return props if props.get("id") == id else find(props.get("children"), id)


def text_of(node):
    """All the words in a piece of the page, as a reader would see them."""
    if isinstance(node, list):
        return " ".join(filter(None, map(text_of, node)))
    if isinstance(node, dict):
        return text_of(node.get("props", {}).get("children"))
    return "" if node is None else str(node)


def pretend(monkeypatch, day):
    from dashboard import helpers
    monkeypatch.setattr(helpers, "today", lambda: day)


THIS_YEAR = date.today().year
EVERY_SEASON = [date(THIS_YEAR, month, 20) for month in range(1, 13)]


def test_page_loads(client):
    """A broken import or layout would take the whole site down."""
    assert client.get("/").status_code == 200
    assert client.get("/_dash-layout").status_code == 200
    assert client.get("/assets/almanac.css").status_code == 200


def test_tabs(client):
    """Each tab is a real link, and only the open one is marked."""
    for path, name in [("/", "This week"), ("/planner", "Planner"), ("/guides", "Guides"), (GUIDE, "Guides")]:
        links = re.findall(r"\{'children': '([^']+)', 'href': '(/[a-z]*)'(, 'aria-current': 'page')?\}|"
                           r"\{'aria-current': 'page', 'children': '([^']+)', 'href': '(/[a-z]*)'\}", str(tab(client, path)[0]))
        assert [a or d for a, _, _, d, _ in links] == ["This week", "Planner", "Guides", "How this works"]
        assert [a or d for a, _, marked, d, _ in links if marked or d] == [name]
    assert '<a href="/about" aria-current="page">' in client.get("/about").get_data(as_text=True)


def test_callback_ids_exist(client):
    """Dash can't check these at startup, because each tab is built when it's opened."""
    page = str(client.get("/_dash-layout").get_json()) + str(tab(client)) + str(tab(client, "/planner")) + str(tab(client, GUIDE))
    for callback in client.get("/_dash-dependencies").get_json():
        # Saving the plan has no output, and Dash makes up a name for it
        outputs = [{"id": o.rsplit(".", 1)[0]} for o in callback["output"].strip(".").split("...") if "." in o]
        for item in outputs + callback["inputs"] + callback["state"]:
            if item["id"].startswith("{"):
                continue  # one per plant in the bed, made by another callback
            assert f"'id': '{item['id']}'" in page, item["id"]


@pytest.mark.parametrize("is_phone", [False, True])
@pytest.mark.parametrize("city", CITIES)
def test_every_callback_works(client, city, is_phone):
    """An error in one callback leaves a blank section, and nothing else would
    report it."""
    results = run_callbacks(client, city, ["Tomato", "Broccoli"], is_phone)
    assert str(THIS_YEAR) in text_of(results["page.children"])
    empty = [name for name, value in results.items()
             if value in (None, [], {}, "") and name not in ("link-note.children", "copy-link.style", "plant-grid.selectedRows", "plant-grid.filterModel",
                                                             "selected-plants-store.data")]
    assert empty == []


@pytest.mark.parametrize("path", ["/", "/planner", "/guides", GUIDE])
@pytest.mark.parametrize("city", CITIES)
def test_every_tab_opens_for_every_city(client, city, path):
    """From a saved plan and from a link, the city must come back as it was."""
    saved = {"version": 4, "city": city, "plants": ["Tomato"], "bed": {}}
    link = f"?city={city.lower().replace(' ', '-')}&plants=1&v=4"
    for opened in ({"saved": saved}, {"query": link}):
        page, plan = open_tab(client, path, **opened)
        assert len(text_of(page)) > 500
        if not path.startswith("/guides"):  # a guide doesn't load the plan
            assert plan["city"] == city and plan["plants"] == ["Tomato"]
    if path == "/":
        assert find(page, "city-dropdown")["value"] == city


@pytest.mark.parametrize("city", CITIES)
def test_soil_line_stays_in_the_year_chart(client, city):
    """Kuna's soil is hotter than any Oregon city's, and its line ran off the top."""
    from urllib.parse import unquote
    year = unquote(str(run_callbacks(client, city, [], only="year.children")["year.children"]))
    heights = [float(point.split()[1]) for point in re.search(r'd="M([^"]+)"', year)[1].split(" L")]
    assert len(heights) > 70 and min(heights) > 1 and max(heights) < 99


def test_nothing_says_kuna_is_in_oregon(client, monkeypatch):
    """The site's name stays "Oregon", and so do the credits. Nothing else on Kuna's page may.
    In January, when Oregon's cities say that winter rain waters the beds."""
    pretend(monkeypatch, date(THIS_YEAR, 1, 15))
    assert "Winter rain covers it" in text_of(run_callbacks(client, "Bend", [], only="six-weeks.children")["six-weeks.children"])
    results = run_callbacks(client, "Kuna", [])
    for part, value in results.items():
        if part != "page.children":
            assert "Oregon" not in text_of(value) and "winter rain" not in text_of(value).lower(), part


def test_city_menu_is_grouped_by_state(client):
    """Kuna must sit under Idaho, and a heading can't be picked."""
    from dashboard.layout import STATES, city_options
    table = pd.read_csv(ROOT / "data" / "cities.csv").sort_values("city")
    assert set(table["state"]) <= set(STATES), "a new state needs a name, or its cities won't be in the menu"
    options = city_options(dict(zip(table["city"], table["state"])))
    names = [getattr(o["label"], "children", o["label"]) for o in options]
    assert names == [
        "Oregon", "Astoria", "Bend", "Eugene", "Helvetia", "Hood River", "Medford", "Portland", "Idaho", "Kuna"]
    assert [name for name, o in zip(names, options) if o.get("disabled")] == ["Oregon", "Idaho"]


def test_small_text_is_readable():
    """4.5 to 1 is the accessibility standard (WCAG AA) for small text. Each text
    color is checked on every background it's used on, in both themes."""
    from dashboard import theme

    def rgb(color, behind=None):
        if color.startswith("#"):
            return [int(color[i:i + 2], 16) for i in (1, 3, 5)]
        *tint, alpha = [float(n) for n in re.findall(r"[\d.]+", color)]  # a see-through tint over the page
        return [t * alpha + b * (1 - alpha) for t, b in zip(tint, behind)]

    def luminance(color):
        r, g, b = [p / 12.92 if p <= 0.03928 else ((p + 0.055) / 1.055) ** 2.4 for p in (c / 255 for c in color)]
        return 0.2126 * r + 0.7152 * g + 0.0722 * b

    used_on = {
        "ground": ["ink", "muted"],
        "rule-light": ["ink", "muted"],  # picked rows, and a row or menu line under the pointer
        "outside-tint": ["ink", "muted"],  # the bed's blocks
        "frost-tint": ["ink"],  # freeze dates inside the shading, and freezing nights
    }
    css = (ROOT / "dashboard" / "assets" / "almanac.css").read_text(encoding="utf-8")
    assert set(re.findall(r"[ {;]color: var\(--([a-z-]+)\)", css)) == set(used_on["ground"]), "a new text color needs a check here"
    backgrounds = set(re.findall(r"background: var\(--([a-z-]+)\)", css))
    assert backgrounds <= set(used_on) | {"soil", "ink", "outside"}, "bars and dots hold no text; anything new needs a check here"
    for name, colors in [("light", theme.LIGHT), ("dark", theme.DARK)]:
        for background, texts in used_on.items():
            behind = rgb(colors[background], rgb(colors["ground"]))
            for text in texts:
                low, high = sorted([luminance(behind), luminance(rgb(colors[text]))])
                assert (high + 0.05) / (low + 0.05) >= 4.5, f"{text} on {background}, {name}"


def test_both_themes_have_every_color():
    from dashboard.theme import COLORS, DARK, LIGHT
    assert LIGHT.keys() == DARK.keys() == COLORS.keys()
    css = (ROOT / "dashboard" / "assets" / "almanac.css").read_text(encoding="utf-8")
    assert set(re.findall(r"var\(--([a-z-]+)\)", css)) <= {*LIGHT, "serif", "sans", "names"}


@pytest.mark.parametrize("path", ["/", "/planner", "/about"])
def test_theme_is_set_before_the_page_is_drawn(client, path):
    html = client.get(path).get_data(as_text=True)
    head = html[:html.index("<body")]
    assert "root.dataset.theme" in head and ":root[data-theme=dark]" in head
    assert head.index("<style>:root") < head.index("almanac.css")


def test_design_rules():
    """The look in CLAUDE.md: no emoji, shadows, gradients or other fonts, no
    colors outside theme.py, and nothing under 12px."""
    code = {p: p.read_text(encoding="utf-8") for p in (ROOT / "dashboard").rglob("*") if p.suffix in (".py", ".css")}
    for path, text in code.items():
        name = path.name
        assert not re.search("[\U0001F000-\U0001FAFF\u2600-\u27BF]", text), f"emoji in {name}"
        if path.parent.name != "dashboard" or name != "theme.py":
            colors = re.findall(r"#[0-9A-Fa-f]{3,8}\b(?![\w-])|rgba?\(", re.sub(r"#\d+\b", "", text))
            assert not colors, f"{colors} in {name} should come from theme.py"
        # Named colors too. The soil curve's black is a mask, so it's never seen.
        named = re.findall(r"""(?:color|background|border[a-z-]*|fill|stroke)["']?\s*[:=]\s*["']?[^;"'{}]*?\b(white|black|red|green|blue|gr[ae]y|hsla?|oklch)\b(?!-)""", text)
        assert named == (["black"] if name == "year.py" else []), f"{named} in {name}"
    css = code[ROOT / "dashboard" / "assets" / "almanac.css"]
    # The hatching on paths and squares kept empty is hard lines, the one use CSS has no other word for
    hatching = re.findall(r"^\.(?:path|keep) \{ background: repeating-linear-gradient\(-?45deg, var\(--muted\) 0 1px, transparent 1px \d+px\); \}$", css, re.M)
    assert len(hatching) == 2 == css.count("-gradient(") and not re.search(r"box-shadow: (?!none)", css)
    sizes = [int(size) for size in re.findall(r"(?:font-size: |font: (?:\d+ )?)(\d+)px", css)]
    assert sizes and min(sizes) >= 12


def test_accent_colors_are_never_on_words():
    """Blue words in a sentence looked like links. test_phone.py checks the drawn page too."""
    css = (ROOT / "dashboard" / "assets" / "almanac.css").read_text(encoding="utf-8")
    assert set(re.findall(r"[ {;]color: var\(--([a-z-]+)\)", css)) == {"ink", "muted"}


def test_chart_tooltips_have_no_colored_words(client):
    """Plotly writes a line's name in the line's color beside its tooltip, unless it's told not to."""
    charts = [value for name, value in run_callbacks(client, "Portland", []).items() if name.endswith("-figure.data")]
    assert len(charts) == 2
    for chart in charts:
        for line in chart["data"]:
            assert line["hoverinfo"] == "skip" if "hoverinfo" in line else line["hovertemplate"].endswith("<extra></extra>")


def test_blue_is_only_frost_and_green_is_only_plants():
    """Controls once borrowed both, so a selected option looked like a freeze warning."""
    css = (ROOT / "dashboard" / "assets" / "almanac.css").read_text(encoding="utf-8")
    css = re.sub(r"/\*.*?\*/", "", css, flags=re.S)
    for color, meaning in [("frost", r"frost|freezing"), ("outside", r"outside|\.block|\.tick")]:
        for rule in re.findall(r"([^{}]+)\{[^{}]*var\(--" + color + r"(?:-tint)?\)", css):
            assert re.search(meaning, rule), f"{rule.strip()} uses {color}"
    code = "".join(p.read_text(encoding="utf-8") for p in (ROOT / "dashboard").rglob("*.py") if p.name != "theme.py")
    assert not re.findall(r"""COLORS\["(?:frost|outside)""", code)


def test_can_be_added_to_a_home_screen(client):
    from dashboard.theme import DARK, LIGHT
    for path in ["/", "/planner", "/about"]:
        assert 'rel="manifest" href="/assets/manifest.json"' in client.get(path).get_data(as_text=True)
    manifest = client.get("/assets/manifest.json").get_json()
    assert manifest["start_url"] == "/" and manifest["theme_color"] == LIGHT["ground"]
    for icon in manifest["icons"]:
        png = client.get(icon["src"]).data
        size = int.from_bytes(png[16:20], "big")  # a PNG keeps its width here
        assert png.startswith(b"\x89PNG") and icon["sizes"] == f"{size}x{size}"
    for file, colors in [("icon.svg", LIGHT), ("icon-dark.svg", DARK)]:
        svg = client.get(f"/assets/{file}").get_data(as_text=True)
        assert set(re.findall(r'(?:fill|stroke)="([^"]+)"', svg)) <= {*colors.values(), "none"}


# ── Saving ────────────────────────────────────────────────────────────────────
def test_saved_plan_comes_back(client):
    saved = {"unit": "F", "city": "Bend", "plants": ["Garlic", "Tomato"], "bed": {"width": 3, "length": 10, "mode": "up", "counts": {"Tomato": 2}}}
    page, plan = open_tab(client, saved=saved)
    assert plan == saved
    assert find(page, "city-dropdown")["value"] == "Bend"
    assert [row["Plant"] for row in find(page, "plant-grid")["selectedRows"]] == ["Garlic", "Tomato"]


@pytest.mark.parametrize("saved", [
    None, [], "text", 7, {}, {"city": ["Bend"], "plants": "Tomato", "bed": []},
    {"city": "Atlantis", "plants": [None, 3, {"a": 1}, "Triffid"], "bed": {"width": "wide", "length": -1, "counts": [1]}},
    {"plants": None, "bed": {"width": 9e99, "length": None, "counts": {"Triffid": 2, "Tomato": "many", "Pepper": 1000.5}}},
])
def test_unusable_saved_plan_falls_back(client, saved):
    """Storage can hold anything: an older version's format, or a plant since removed."""
    fresh = {"unit": "F", "city": "Portland", "plants": [], "bed": {"width": 4, "length": 8, "mode": "out", "counts": {}}}
    assert open_tab(client, saved=saved)[1] == fresh


def test_starting_counts_are_not_kept(client):
    """The page drops them, so keeping one would make opening the page look like a change."""
    saved = {"version": 2, "plants": ["Carrot"], "bed": {"counts": {"Carrot": 16, "Tomato": 3}}}
    assert open_tab(client, saved=saved)[1]["bed"]["counts"] == {"Tomato": 3}


RESET = "each count was reset to fill its space once"


@pytest.mark.parametrize("path", ["/", "/planner"])
def test_counts_saved_as_squares_are_reset(client, path):
    """Copied from the page as it was before the spacing change, when 3 carrots meant 3 squares."""
    old = {"unit": "F", "city": "Bend", "plants": ["Carrot", "Tomato"], "bed": {"width": 3, "length": 10, "counts": {"Carrot": 3, "Tomato": 2}}}
    page, plan = open_tab(client, path, saved=old)
    assert plan == {**old, "bed": {"width": 3, "length": 10, "mode": "out", "counts": {}}}
    assert RESET in text_of(page)
    # Not when there was nothing to reset, or the counts were already plants
    for bed in ({**old["bed"], "counts": {}}, {**old["bed"], "counts": {"Triffid": 3}}, {**old["bed"], "counts": [3]}, {**old["bed"], "mode": "out"}):
        assert RESET not in text_of(open_tab(client, path, saved={**old, "bed": bed})[0])
    page, plan = open_tab(client, path, saved={**old, "version": 2})
    assert plan["bed"]["counts"] == {"Carrot": 3, "Tomato": 2} and RESET not in text_of(page)


@pytest.mark.parametrize("path", ["/", "/planner"])
def test_counts_in_an_old_link_are_reset(client, path):
    carrot, tomato = PLANT_IDS["Carrot"], PLANT_IDS["Tomato"]
    old = f"?city=bend&plants={tomato},{carrot}&bed=3x10&n={tomato}:2,{carrot}:3"
    page, plan = open_tab(client, path, query=old)
    assert plan == {"unit": "F", "city": "Bend", "plants": ["Carrot", "Tomato"], "bed": {"width": 3, "length": 10, "mode": "out", "counts": {}}}
    assert RESET in text_of(page)
    # Links with a way of growing came after the change, and so did links with a version
    for new in (old + "&grow=up", old + "&v=2"):
        page, plan = open_tab(client, path, query=new)
        assert plan["bed"]["counts"] == {"Carrot": 3, "Tomato": 2} and RESET not in text_of(page)


# ── Shared links ──────────────────────────────────────────────────────────────
PLANT_IDS = pd.read_csv(ROOT / "data" / "plants.csv").set_index("common_name")["plant_id"].to_dict()


def test_link_is_short_and_readable():
    from dashboard.saved_plan import to_link
    plan = {"unit": "F", "city": "Hood River", "plants": ["Garlic", "Tomato"],
            "beds": [{"name": "Bed 1", "width": 4, "length": 8, "mode": "out", "counts": {"Tomato": 2, "Basil": 5}}]}
    tomato, garlic = PLANT_IDS["Tomato"], PLANT_IDS["Garlic"]
    assert to_link(plan, PLANT_IDS) == f"?city=hood-river&plants={tomato},{garlic}&bed=4x8&n={tomato}:2&v=5"
    plan["beds"][0]["mode"] = "up"
    assert "&bed=4x8&grow=up&n=" in to_link(plan, PLANT_IDS)


@pytest.mark.parametrize("plants, mode", [([], "out"), (["Tomato"], "up"), (sorted(PLANT_IDS), "free")])
@pytest.mark.parametrize("city", CITIES)
def test_link_brings_the_plan_back(client, city, plants, mode):
    from dashboard.saved_plan import to_link
    plan = {"unit": "F", "city": city, "plants": plants, "bed": {"width": 20, "length": 40, "mode": mode, "counts": {"Tomato": 0}}}
    saved = {"unit": "F", "city": "Bend", "plants": ["Kale"], "bed": {"width": 3, "length": 3, "mode": "out", "counts": {"Kale": 9}}}
    link = to_link({**plan, "beds": [{"name": "Bed 1", **plan["bed"]}]}, PLANT_IDS)
    assert open_tab(client, query=link, saved=saved)[1] == plan


@pytest.mark.parametrize("query, expected", [
    ("?city=bend&plants=1,99999,zebra,,-1", {"city": "Bend", "plants": ["Tomato"]}),
    ("?plants=1&n=1:2,99999:3,1:x:y,:,5&bed=4xx8", {"plants": ["Tomato"]}),
    ("?city=atlantis&plants=1&bed=999x-2&n=1:10000", {"plants": ["Tomato"]}),
    ("?bed=2x3&grow=sideways", {"bed": {"width": 2, "length": 3, "mode": "out", "counts": {}}}),
])
def test_bad_parts_of_a_link_are_dropped(client, query, expected):
    fresh = {"unit": "F", "city": "Portland", "plants": [], "bed": {"width": 4, "length": 8, "mode": "out", "counts": {}}}
    assert open_tab(client, query=query, saved={"city": "Medford", "plants": ["Kale"]})[1] == {**fresh, **expected}


@pytest.mark.parametrize("query", ["", "?", "?utm_source=mail", "?plants=", "?city=atlantis&plants=99999&bed=0x0&n=x", "?%ff=%00&&&=="])
def test_address_without_a_plan_keeps_what_is_saved(client, query):
    saved = {"unit": "F", "city": "Medford", "plants": ["Kale"], "bed": {"width": 3, "length": 3, "mode": "out", "counts": {"Kale": 9}}}
    assert open_tab(client, query=query, saved=saved)[1] == saved


def test_link_says_when_it_replaced_a_plan(client):
    kale = {"plants": ["Kale"]}
    for path in ["/", "/planner"]:
        said = lambda **opened: "It replaced the one saved" in text_of(open_tab(client, path, **opened)[0])
        assert said(query="?city=bend", saved=kale)
        assert not said(query="?city=bend", saved=None)
        assert not said(query="?city=portland&plants=" + str(PLANT_IDS["Kale"]), saved=kale)
        assert not said(query="", saved=kale)


def test_blocked_storage_is_admitted(client):
    assert "isn't letting the page save" in text_of(open_tab(client, canSave=False)[0])
    assert "Saved in this browser" in text_of(open_tab(client, canSave=True)[0])


# ── Planner ───────────────────────────────────────────────────────────────────
def draw_plan(beds, picked=(), is_phone=False):
    """(each bed's parts, the sentence about them all)"""
    from dashboard.callbacks.planner import draw_beds
    beds = [{"id": str(n), "name": f"Bed {n}", "width": 4, "length": 8, "mode": "out", "counts": {}, **bed} for n, bed in enumerate(beds, 1)]
    drawn, summary = draw_beds(beds, list(picked), is_phone, "Portland")
    return [{**drawn[bed["id"]], "bed": [part.to_plotly_json() for part in drawn[bed["id"]]["bed"]]} for bed in beds], summary


def draw(picked=(), width=4, length=8, counts=None, is_phone=False, mode="out", **bed):
    return draw_plan([{"width": width, "length": length, "mode": mode, "counts": counts or {}, **bed}], picked, is_phone)[0][0]


def labels(drawn):
    return [square.children for square in drawn["bed"][1]["props"]["children"] if square.className in ("block", "block placed")]


def test_planner_draws_the_design(client):
    bed = draw(["Basil", "Lettuce", "Pepper", "Tomato"], counts={"Basil": 4, "Lettuce": 6, "Pepper": 2, "Tomato": 2})
    assert (bed["squares"], bed["fit"], bed["class"]) == ("32 squares", "Your picks fit, with 19 squares free.", "bed-fit fits")
    assert (bed["free"], bed["left_out"]) == ("19", "")
    assert labels(bed) == ["Tomato"] * 2 + ["Pepper"] * 2 + ["Basil 4", "Lettuce 4", "Lettuce 2"]
    assert "2 tomatoes, 2 peppers, 4 basil, 6 lettuce" in bed["bed"][1]["props"]["aria-label"]


@pytest.mark.parametrize("picked, width, length, counts, fit, fits", [
    ([], 4, 8, {}, "The 18 starter plants fit exactly.", True),
    (["Tomato"], 2, 2, {}, "Your picks fit exactly.", True),
    (["Tomato"], 1, 5, {}, "This bed is too small for tomato.", False),
    (["Lettuce"], 1, 1, {"Lettuce": 5}, "Your picks are over by 1 square.", False),
    (["Zucchini"], 4, 8, {"Zucchini": 6}, "Your picks are over by 4 squares. 2 are still free, but not in the right shape for zucchini.", False),
    (["Tomato"], 3, 3, {"Tomato": 2}, "5 squares are free, but this layout has room for only 1 of 2 tomatoes.", False),
    (["Lettuce"], 1, 2, {}, "Your picks fit, with 1 square free.", True),
    (["Lettuce"], 1, 1, {"Lettuce": 0}, "Nothing is in the bed yet.", True),
])
def test_planner_says_what_fits(client, picked, width, length, counts, fit, fits):
    bed = draw(picked, width, length, counts)
    assert (bed["fit"], bed["class"]) == (fit, "bed-fit fits" if fits else "bed-fit over")
    assert bool(bed["left_out"]) != fits


@pytest.mark.parametrize("mode, free", [("out", 0), ("up", 6), ("free", 6)])
def test_the_starter_plants_fit_the_starter_bed(client, mode, free):
    """The first thing a newcomer sees should be a bed that works."""
    drawn = draw(mode=mode)
    assert (drawn["class"], drawn["free"]) == ("bed-fit fits", str(free))
    assert drawn["starters"].startswith("2 more of the starter plants don't fit") and draw(["Tomato"])["starters"] == ""


def test_grow_up_puts_climbers_on_a_trellis(client):
    picks = ["Cucumber", "Lettuce", "Tomato"]
    out, up = draw(picks), draw(picks, mode="up")
    assert (out["free"], up["free"]) == ("23", "29")
    assert "On it: cucumber and tomato." in up["trellis"] and out["trellis"] == ""
    assert "A trellis runs along the north edge" in up["bed"][1]["props"]["aria-label"]
    assert "className='trellis'" not in str(out["bed"]) and "className='trellis'" in str(up["bed"])
    assert draw(["Lettuce"], mode="up")["trellis"] == "Nothing in this bed is on a trellis."
    full = draw(["Tomato"], 4, 4, {"Tomato": 6}, mode="up")
    assert full["fit"] == "4 of 6 tomatoes fit on the trellis; 2 don't. 12 squares are free in the rest of the bed."


def test_free_standing_lifts_the_trellis_limit(client):
    counts = {"Tomato": 10}
    up, free = draw(["Tomato"], counts=counts, mode="up"), draw(["Tomato"], counts=counts, mode="free")
    assert up["fit"].startswith("8 of 10 tomatoes fit on the trellis; 2 don't.")
    assert up["left_out"] == "Didn't fit (no room left on the trellis): 2 tomatoes."
    assert free["fit"] == "Your picks fit, with 22 squares free."
    assert "stakes, cages or poles: tomato." in free["trellis"] and "className='trellis'" not in str(free["bed"])
    assert "needs a stake" in draw(["Lettuce"], mode="free")["trellis"]


@pytest.mark.parametrize("picked, width, length, counts, fit", [
    # Counted in squares this is over by one, but the trellis is the limit
    (["Tomato"], 4, 8, {"Tomato": 33}, "8 of 33 tomatoes fit on the trellis; 25 don't. 24 squares are free in the rest of the bed."),
    (["Marionberry"], 20, 3, {}, "The trellis is too short for marionberry. 60 squares are free in the rest of the bed."),
    (["Lettuce", "Tomato"], 2, 2, {"Tomato": 3, "Lettuce": 12}, "2 of 3 tomatoes fit on the trellis; 1 doesn't. The bed is also over by 2 squares."),
    (["Tomato", "Zucchini"], 4, 4, {"Tomato": 5, "Zucchini": 2}, "4 of 5 tomatoes fit on the trellis; 1 doesn't."),
    (["Cucumber", "Tomato"], 4, 1, {"Cucumber": 3, "Tomato": 1},
     "2 of 3 cucumbers fit on the trellis; 1 doesn't. There's no room left on the trellis for tomato. 3 squares are free in the rest of the bed."),
])
def test_grow_up_says_which_limit_was_reached(client, picked, width, length, counts, fit):
    assert draw(picked, width, length, counts, mode="up")["fit"] == fit


def test_the_bed_stays_beside_a_long_list(client):
    """tests/test_phone.py scrolls a real page. This is the height it works from."""
    assert draw()["style"] == {"--tall": "530px"}
    assert draw(width=20, length=20)["style"] == {"--tall": "890px"}


def test_corn_starts_as_a_block(client):
    drawn = draw(["Sweet Corn"])
    assert labels(drawn) == ["Sweet Corn 4"] * 4
    narrow = draw(["Sweet Corn"], 1, 8)
    assert narrow["fit"] == "This bed is too small for sweet corn."
    assert "to pollinate, and the bed is 1 by 8): 16 sweet corn." in narrow["left_out"]


def test_moved_blocks(client):
    """A moved block keeps its place and its mark, and one that no longer fits says so."""
    drawn = draw(["Broccoli", "Tomato"], at={"Tomato": [[2, 5, 2]]})
    block, = [b for b in drawn["bed"][1]["props"]["children"] if b.className == "block placed"]
    assert block.style["gridArea"].startswith("3 / 6 /") and block.title.endswith("placed by you")
    assert "Placed by you" in str(drawn["bed"]) and drawn["loose"] == "" and drawn["auto_style"] == {}
    smaller = draw(["Broccoli", "Tomato"], 4, 5, at={"Tomato": [[2, 5, 2]]})
    assert smaller["loose"] == "Tomato no longer fits where you put it, so it was placed for you."
    assert "Placed by you" not in str(smaller["bed"])
    assert "Placed by you" not in str(draw(["Tomato"])["bed"]) and draw(["Tomato"])["auto_style"] == {"display": "none"}


def test_arranging_by_planting_time(client):
    """Lettuce goes out in March here and tomatoes in May."""
    def order(by):
        return list(dict.fromkeys(label.rstrip(" 0123456789") for label in labels(draw(["Lettuce", "Tomato"], arrange=by))))
    assert order("height") == ["Tomato", "Lettuce"] and order("time") == ["Lettuce", "Tomato"]


def test_places_are_saved_and_shared():
    from dashboard.saved_plan import clean, from_link, to_link
    ids, cities = {"Tomato": 1, "Basil": 2}, ["Bend", "Portland"]
    moved = {"width": 4, "length": 8, "mode": "out", "counts": {}, "arrange": "size", "at": {"Tomato": [[0, 4, 2], [2, 0, 2]]}}
    def bed_of(plan):
        bed, = clean(plan, cities, ids)["beds"]
        return bed

    plan = clean({"version": 4, "city": "Bend", "plants": ["Tomato", "Basil"], "bed": moved}, cities, ids)
    assert plan["beds"] == [{"name": "Bed 1", **moved}]
    link = to_link(plan, ids)
    assert "by=size" in link and "at=1:0.4.2,1:2.0.2" in link
    assert bed_of(from_link(link, cities, ids)) == plan["beds"][0]
    # Older links and plans have no places, and a damaged one is dropped
    old = bed_of(from_link("?city=bend&plants=1&bed=4x8&v=3", cities, ids))
    assert "at" not in old and "arrange" not in old
    for bad in ["at=1:a.b.c", "at=1:0.4", "at=9:0.0.1", "at=1:-1.0.1", "at=1:99.0.1", "at=:::", "by=nonsense"]:
        assert not {"at", "arrange"} & set(bed_of(from_link(f"?plants=1&v=4&{bad}", cities, ids))), bad
    for bad in ["x", [1], {"Tomato": 3}, {"Tomato": [[1, 2]]}, {"Tomato": [[None, 1, 1]]}, {"Nope": [[0, 0, 1]]}]:
        assert "at" not in bed_of({"version": 4, "bed": {**moved, "at": bad}}), bad
    # A long link can't make the server lay out thousands of places, or the same one twice
    many = {name: [[r, c, 1] for r in range(20) for c in range(40)] for name in ids}
    assert sum(map(len, bed_of({"version": 4, "bed": {**moved, "at": many}})["at"].values())) == 100
    assert bed_of({"version": 4, "bed": {**moved, "at": {"Basil": [[1, 1, 1]] * 9}}})["at"] == {"Basil": [[1, 1, 1]]}


def test_no_room_is_never_said_of_a_plant_in_the_bed(client):
    """Every plant at once, in beds too small for them."""
    for mode in ("out", "up", "free"):
        for width, length in [(1, 6), (3, 3), (4, 8), (10, 12)]:
            drawn = draw(sorted(PLANT_IDS), width, length, mode=mode)
            planted = {b.title.split(",")[0].lower() for b in drawn["bed"][1]["props"]["children"] if b.className == "block"}
            for said in re.findall(r"no room (?:for|left on the trellis for) ([^.]*)", drawn["fit"].lower()):
                named = re.split(r", | and ", said.split(" and room for only")[0])
                assert not planted & set(named), drawn["fit"]


def test_amounts_read_well():
    from dashboard.almanac import amount
    assert [amount(2, n) for n in ("Cherry Tomato", "Pole Bean", "Raspberry", "Lily", "Garlic", "Butternut Squash", "Brussels Sprouts")] == [
        "2 cherry tomatoes", "2 pole beans", "2 raspberries", "2 lilies", "2 garlic", "2 butternut squash", "2 Brussels sprouts"]
    assert amount(1, "Tomato") == "1 tomato"


def test_small_squares_use_the_list_numbers(client):
    """On a phone a name won't fit in one square, so it shows its place in the list."""
    phone = draw(["Lettuce", "Tomato"], is_phone=True)
    assert labels(phone) == ["Tomato", "1"]
    assert phone["rows_class"] == "bed-rows numbered"
    assert draw(["Lettuce", "Tomato"])["rows_class"] == "bed-rows"


def test_large_beds_say_what_is_in_unlabeled_squares(client):
    drawn = draw(["Garlic", "Tomato"], 1, 40, {"Garlic": 27, "Tomato": 0}, is_phone=True)
    assert labels(drawn) == ["", "", ""]
    assert "Row 1 from the north: 27 garlic" in str(drawn["bed"][-1])


def test_planner_lists_the_plants(client):
    page = open_tab(client, "/planner", saved={"version": 2, "plants": ["Tomato"], "bed": {"counts": {"Tomato": 3}}})[0]
    row, = find(page, {"type": "bed-rows", "bed": "1"})["children"]
    assert "'value': 3" in str(row)
    options = find(page, "add-plant")["options"]
    assert "Tomato" not in options and "Basil" in options
    assert len(find(tab(client, "/planner"), {"type": "bed-rows", "bed": "1"})["children"]) == 18


# ── Several beds ──────────────────────────────────────────────────────────────
def test_the_summary_covers_every_bed(client):
    """Bed 1 has the picks no other bed has, and the ones it shares."""
    beds = [{"path": [[0, 3], [1, 3]], "plants": ["Tomato"]}, {"width": 3, "length": 3, "mode": "up", "plants": ["Basil", "Tomato"], "keep": [[2, 2]]}, {}]
    (first, second, third), summary = draw_plan(beds, ["Basil", "Kale", "Tomato"])
    assert summary == "3 beds, 73 squares, 63 free, 2 path squares, 1 square kept empty."
    assert labels(first) == ["Tomato", "Kale"] and labels(second) == ["Tomato", "Basil 4"] and labels(third) == []
    assert first["fit"].endswith("2 path squares.") and second["fit"].endswith("1 square kept empty.")
    assert "trellis" in second["trellis"] and first["trellis"] == "" and third["fit"] == "Nothing is in the bed yet."
    assert draw_plan([{}])[1] == "1 bed, 32 squares, none free."


def test_marks_outside_a_smaller_bed_are_left_out_with_a_note(client):
    path = [[row, 7] for row in range(4)]
    assert draw(["Kale"], path=path)["loose"] == ""
    assert draw(["Kale"], length=7, path=path)["loose"] == "4 marked squares are outside the bed at this size, so they were left out."
    from dashboard.saved_plan import clean
    assert "path" not in clean({"version": 5, "beds": [{"width": 4, "length": 7, "path": path}]}, ["Bend"], PLANT_IDS)["beds"][0]


def test_marked_squares_are_described(client):
    squares = [part for part in draw(["Kale"], path=[[0, 1]], keep=[[3, 7]])["bed"][1]["props"]["children"] if part.className.startswith("square")]
    said = {part.className: part.to_plotly_json()["props"]["aria-label"] for part in squares}
    assert said["square marked path"] == "Row 1 from the north, column 2, path. Press Enter to clear it."
    assert said["square marked keep"] == "Row 4 from the north, column 8, kept empty. Press Enter to clear it."
    assert [part.tabIndex for part in squares].count(0) == 1, "the Tab key should stop once, not at every square"


def test_water_groups(client):
    drawn = draw(["Bush Bean", "Carrot", "Lettuce"], arrange="water")
    assert [p.children[0].children + p.children[1] for p in drawn["groups"]] == ["High water lettuce", "Medium water carrot", "Low water bush bean"]
    assert "mixes plants" in str(drawn["mixed"]) and "/guides/watering-drip-sprinklers-hand" in str(drawn["mixed"])
    assert "South, water on this side" in str(drawn["bed"])
    # A plant with a count of 0 isn't in the bed
    assert draw(["Bush Bean", "Carrot", "Lettuce"], counts={"Lettuce": 0})["mixed"] == ""
    assert "The water is on the east side." in str(draw(["Lettuce"], arrange="water", water="east")["bed"])


def test_water_groups_count_only_what_was_planted(client):
    drawn = draw(["Lettuce", "Pumpkin", "Tomato"], 1, 2)
    assert "too small for" in drawn["fit"] and drawn["mixed"] == "" and len(drawn["groups"]) == 1


def test_it_says_when_plants_cannot_be_grouped(client):
    picks = ["Blueberry", "Fern", "Oakleaf Lettuce", "Rhubarb", "Spinach", "Tatsoi", "Zucchini"]
    drawn = draw(picks, arrange="water")
    assert drawn["class"] == "bed-fit fits" and "arranged another way" in drawn["loose"]
    assert draw(picks)["loose"] == "" == draw(["Lettuce", "Tomato"], arrange="water")["loose"]


def test_every_plant_has_a_water_group():
    con = duckdb.connect(str(ROOT / "data" / "weather.db"), read_only=True)
    assert con.execute("SELECT COUNT(*) FROM plants LEFT JOIN plant_water USING (plant_id) WHERE water_need IS NULL").fetchone()[0] == 0
    con.close()


MANY = [
    {"name": "Bed 1", "width": 4, "length": 8, "mode": "out", "counts": {"Tomato": 2}, "path": [[0, 3], [0, 4], [1, 3]], "keep": [[2, 2]], "plants": ["Tomato"]},
    {"name": "Herbs & more", "width": 3, "length": 3, "mode": "up", "counts": {}, "arrange": "water", "water": "east", "at": {"Basil": [[0, 0, 1]]}, "plants": ["Basil", "Tomato"]},
    {"name": "Bed 3", "width": 1, "length": 40, "mode": "free", "counts": {}},
]


def test_several_beds_are_saved_and_shared(client):
    from dashboard.saved_plan import to_link
    saved = {"version": 5, "unit": "F", "city": "Bend", "plants": ["Basil", "Kale", "Tomato"], "beds": MANY}
    plan = open_tab(client, "/planner", saved=saved)[1]
    assert plan == {key: value for key, value in saved.items() if key != "version"}
    link = to_link(plan, PLANT_IDS)
    assert "path=0.3-4,1.3&keep=2.2&bed2=3x3&name2=Herbs%20%26%20more" in link and "by2=water&water2=east" in link
    assert open_tab(client, "/planner", query=link)[1] == plan


@pytest.mark.parametrize("beds", [None, "x", [], [None, 3], [{"name": 7, "path": "x", "keep": [[1], ["a", "b"], None], "plants": [3], "water": "up"}]])
def test_unusable_beds_fall_back(client, beds):
    assert open_tab(client, saved={"version": 5, "beds": beds})[1]["bed"] == {"width": 4, "length": 8, "mode": "out", "counts": {}}


def test_a_crafted_plan_is_cut_to_size():
    from dashboard.saved_plan import MAX_NAME, MOST_BEDS, clean, from_link
    link = "?v=5&plants=1&bed=20x40" + "".join(f"&bed{n}=20x40&path{n}=" + ",".join(f"{r}.0-99999" for r in range(500)) for n in range(2, 60))
    beds = clean(from_link(link, ["Bend"], PLANT_IDS), ["Bend"], PLANT_IDS)["beds"]
    assert len(beds) == MOST_BEDS and all(len(bed.get("path", [])) <= 800 for bed in beds)
    assert len(clean({"beds": [{"name": "n" * 500}]}, ["Bend"], PLANT_IDS)["beds"][0]["name"]) == MAX_NAME


def test_a_link_too_long_to_open_is_not_offered(client):
    from dashboard.callbacks.open_page import link_to_plan
    scattered = [[r, c] for r in range(20) for c in range(40) if (r + c) % 2]
    beds = [{"name": f"Bed {n}", "width": 20, "length": 40, "mode": "out", "counts": {}, "path": scattered} for n in (1, 2)]
    opened = {"address": "https://example.org/planner"}
    link, note, style = link_to_plan("Bend", ["Tomato"], beds, "F", opened)
    assert link == "" and "too long for a link" in note and "still saved in this browser" in note and style == {"display": "none"}
    link, note, style = link_to_plan("Bend", ["Tomato"], [{**beds[0], "path": []}], "F", opened)
    assert link.startswith("https://example.org/planner?city=bend") and note == "" and style == {}


# ── Briefing ──────────────────────────────────────────────────────────────────
def test_starter_plants_exist():
    """A misspelled name in the starter list would silently drop that plant."""
    from dashboard.almanac import COMMON_PLANTS
    assert set(COMMON_PLANTS) <= set(pd.read_csv(ROOT / "data" / "plants.csv")["common_name"])


@pytest.mark.parametrize("city", CITIES)
def test_briefing_reads_well_all_year(client, monkeypatch, city):
    """The sentences are put together from parts, so check them in every month,
    with the starter plants and with a pair that may have nothing to do."""
    for day in EVERY_SEASON:
        pretend(monkeypatch, day)
        for plants in ([], ["Garlic", "Luffa"]):
            text = text_of(run_callbacks(client, city, plants, only="briefing.children")["briefing.children"])
            assert not re.search(r"None |nan|  \.|\.\.|, \.", text.replace("None of these", "")), text
            assert "freeze" in text or "Frost" in text or "Hold off" in text or "check for frost" in text, text
            assert "ater" in text, text


def test_briefing_sentences():
    """Winter, spring and fall in Portland, from made-up plans."""
    from dashboard.almanac import briefing
    year = 2026
    frost = ("Portland", date(year, 4, 14), date(year, 11, 29), 30, 2)

    def entry(name, status, start, last, indoor=None, warning=None, freeze=None):
        return {"plant": {"common_name": name}, "actions": [(status, "")], "warning": warning, "freeze": freeze,
                "windows": [{"indoor_start": indoor, "outdoor_start": start, "last_planting_date": last}]}

    def words(plan, today):
        return " ".join(text for text, _ in briefing(plan, frost, today))

    tomato = ("Tomato", "Not yet", date(year, 5, 17), date(year, 7, 13), date(year, 4, 5))
    assert words([entry(*tomato)], date(year, 12, 23)) == (
        "Nothing goes in the ground this week. Frost stays likely until about April 14. "
        "Next to start indoors: tomato, from about April 5 next year.")
    assert words([entry(*tomato)], date(year, 5, 13)).startswith(
        "Nothing goes in the ground until May 17, when it's time for tomato.")
    growing = [entry(name, "Sow outside", date(year, 5, 1), date(year, 6, n), warning=None)
               for n, name in enumerate(["Beet", "Kale", "Brussels Sprouts", "Pea"], 10)]
    text = words(growing, date(year, 5, 20))
    assert "Four crops can go in the ground now, most recently beet, kale and Brussels sprouts." in text
    assert "The first to close is beet, on June 10." in text
    assert "Spring frost has usually passed" in text
    # Each plant has its own limit, so the first cold night for one isn't the first for another
    cold = [entry("Brussels Sprouts", "Sow outside", date(year, 5, 1), date(year, 6, 1), warning="wait", freeze=(date(year, 5, 28), 19.2)),
            entry("Tomato", "Sow outside", date(year, 5, 1), date(year, 6, 1), warning="wait", freeze=(date(year, 5, 21), 31.0))]
    assert ("Hold off on tomato: 31°F forecast May 21; and on Brussels sprouts: 19°F forecast May 28."
            in words(cold, date(year, 5, 20)))


def test_watering_sentence():
    from dashboard.almanac import watering, watering_sentence
    summer, winter = date(2026, 7, 13), date(2026, 1, 12)
    assert watering((0.96, 7), summer)[0] == "No watering"
    assert watering((0.0, 7), winter)[0] == "No watering"
    assert watering((0.3, 7), summer)[0] == "Water about 0.7 inches"
    # No data must not read as "no rain"
    assert "no rain data" in watering((None, 0), summer)[1]
    text = watering_sentence((2.4, 7), winter, (13.34, date(2025, 12, 15), 5), (2.71, date(2026, 1, 21)))
    assert text == ("No watering: 13.3 inches of rain in the five weeks since December 15, "
                    "counting this week's forecast. About 2.7 more should fall by January 21.")
    assert watering_sentence((2.4, 7), winter, None, None) == "No watering: winter rain covers it."
    # Kuna's winters are dry, so rain can't be the reason
    assert watering_sentence((0.1, 7), winter, (1.3, date(2025, 12, 15), 5), None, "ID") == (
        "No watering: beds are dormant in winter. Rain: 1.3 inches in the five weeks since December 15, "
        "counting this week's forecast.")
    assert watering((0.1, 7), winter, "ID")[1] == "Beds are dormant in winter. Watering checks resume in March."


# ── The next six weeks ────────────────────────────────────────────────────────
@pytest.mark.parametrize("day", [date(THIS_YEAR, m, 20) for m in (2, 5, 8, 11)])
def test_six_weeks_in_every_season(client, monkeypatch, day):
    pretend(monkeypatch, day)
    text = text_of(run_callbacks(client, "Portland", [], only="six-weeks.children")["six-weeks.children"])
    assert {2: "onion", 5: "tomato", 8: "lettuce", 11: "garlic"}[day.month] in text


@pytest.mark.parametrize("city", CITIES)
def test_every_date_in_the_six_weeks_is_listed(client, monkeypatch, city):
    """Compares the list with the planting table itself, month by month. A date
    missing here is a job someone misses."""
    import duckdb
    from dashboard.almanac import COMMON_PLANTS, in_prose
    rows = duckdb.connect("data/weather.db", read_only=True).execute("""
        SELECT p.common_name, w.indoor_start, w.outdoor_start FROM planting_windows w JOIN plants p USING (plant_id)
        WHERE w.city = ? AND w.status = 'ok' AND list_contains(?, p.common_name)
    """, [city, COMMON_PLANTS]).fetchall()
    for day in EVERY_SEASON:
        pretend(monkeypatch, day)
        agenda = run_callbacks(client, city, [], only="six-weeks.children")["six-weeks.children"][-1]["props"]["children"]
        listed = {tuple(text_of(cell) for cell in row["props"]["children"][:2]) for row in agenda}
        for name, *dates in rows:
            for start in filter(None, dates):
                for d in (start, start + timedelta(days=365)):
                    if day < d <= day + timedelta(days=42):
                        assert any(when == f"{d:%b} {d.day}" and in_prose(name) in what for when, what in listed), (day, name, d)


def test_close_dots_merge():
    from dashboard.callbacks.six_weeks import merge_dots
    d = lambda n: date(2026, 5, n)
    assert merge_dots([(d(4), "outside"), (d(1), "indoors"), (d(2), "outside"), (d(4), "outside")]) == [
        (d(1), d(2), ["indoors", "outside"]), (d(4), d(4), ["outside"])]


def test_quiet_weeks_say_so(client, monkeypatch):
    """Late December in Portland has nothing to do for weeks. A blank list
    would look broken."""
    pretend(monkeypatch, date(THIS_YEAR, 12, 23))
    text = text_of(run_callbacks(client, "Portland", [], only="six-weeks.children")["six-weeks.children"])
    assert "Nothing to start or plant" in text
    assert "Start" in text  # January's and February's dates, from next year
    assert "No watering" in text


def test_each_plant_gets_its_own_frost_warning():
    """Tomato can't take the frost that kale can. One shared warning once gave
    tomato a freeze date a week too late."""
    from dashboard.almanac import open_now
    def entry(name, freeze):
        return {"plant": {"common_name": name, "planting_pattern": "one_window"}, "windows": [],
                "actions": [("Transplant outside", "By Jul 12")], "warning": "wait", "freeze": freeze}
    row, = open_now([entry("Kale", (date(2026, 5, 28), 19)), entry("Tomato", (date(2026, 5, 21), 31))])
    assert row["what"] == "Transplant kale and tomato outside"
    assert row["warning"] == "Tomato: wait, 31°F forecast May 21. Kale: wait, 19°F forecast May 28."


def test_fall_jobs_say_sow_or_transplant(client, monkeypatch):
    pretend(monkeypatch, date(THIS_YEAR, 7, 15))
    text = text_of(run_callbacks(client, "Portland", ["Broccoli", "Carrot"], only="six-weeks.children")["six-weeks.children"])
    assert "Transplant broccoli outside, for fall" in text
    assert "Sow carrot outside, for fall" in text


def test_too_late_for_seeds():
    """Once seeds can't be ready in time, say to buy a seedling."""
    from dashboard.almanac import six_weeks
    plant = {"common_name": "Pepper", "planting_pattern": "one_window", "direct_sow": False, "weeks_indoor_before_transplant": 8}
    window = {"status": "ok", "window_type": "Main", "repeat_every_weeks": None, "indoor_start": date(2026, 4, 4),
              "outdoor_start": date(2026, 5, 30), "last_planting_date": date(2026, 6, 27)}
    def why(today):
        return six_weeks([{"plant": plant, "windows": [window]}], {(5, 30): 60}, date(2026, 4, 14), today)[0]["why"]
    assert "buy a seedling" not in why(date(2026, 5, 1))
    assert "too late for seeds: buy a seedling" in why(date(2026, 5, 4))


# ── The year ──────────────────────────────────────────────────────────────────
def test_year_shows_every_window(client):
    """Broccoli has a spring and a fall window; losing one would hide half of
    the advice."""
    year = str(run_callbacks(client, "Portland", ["Broccoli"], only="year.children")["year.children"])
    assert year.count("'bar outside") == 2
    assert "spring and fall" in year


def test_repeat_sowings_are_ticks(client):
    year = str(run_callbacks(client, "Portland", ["Bush Bean"], only="year.children")["year.children"])
    assert "sow every 2 weeks" in year
    assert year.count("'tick'") >= 3


def test_plant_without_a_window_is_explained(client):
    """A plant that can't ripen in a city must say so, not leave a gap."""
    year = text_of(run_callbacks(client, "Astoria", ["Luffa", "Tomato"], only="year.children")["year.children"])
    assert "too short or cool" in year
    assert "choose early varieties and protect" in year


@pytest.mark.parametrize("city", CITIES)
def test_bars_stay_inside_the_year(client, city):
    names = pd.read_csv(ROOT / "data" / "plants.csv")["common_name"].tolist()
    year = str(run_callbacks(client, city, names, only="year.children")["year.children"])
    bars = re.findall(r"'left': '([\d.]+)%', 'width': '([\d.]+)%'", year)
    assert len(bars) > 300
    assert all(0 <= float(left) and float(left) + float(width) <= 100.5 for left, width in bars)


# ── The picker and the export ─────────────────────────────────────────────────
def test_filters_match_the_grid(client):
    """The filters compare text with the grid's own short labels. If one is
    renamed without the other, the filter would hide every plant."""
    from dashboard.callbacks.plants import filter_plant_grid
    page = tab(client)
    rows = find(page, "plant-grid")["rowData"]
    assert len(rows) == len(pd.read_csv(ROOT / "data" / "plants.csv"))
    assert set(find(page, "growing-season-filter")["options"]) == {row["Season"] for row in rows}
    assert set(find(page, "harvest-type-filter")["options"]) == {row["Type"] for row in rows}
    model = filter_plant_grid("Cool", "Herb", "bees")
    assert {column: rule["filter"] for column, rule in model.items()} == {
        "Season": "Cool", "Type": "Herb", "Pollinators": "bees"}
    assert any(row["Season"] == "Cool" and row["Type"] == "Herb" and "bees" in row["Pollinators"] for row in rows)


def test_select_all_vegetables(client):
    from dashboard.callbacks.plants import with_vegetables
    rows = find(tab(client), "plant-grid")["rowData"]
    basil = [row for row in rows if row["Plant"] == "Basil"]
    plants = pd.read_csv(ROOT / "data" / "plants.csv")
    edible = set(plants[plants["harvest_type"] == "Vegetable/Fruit"]["common_name"])
    assert {row["Plant"] for row in with_vegetables(rows, basil, fruit=True)} == edible | {"Basil"}

    vegetables = {row["Plant"] for row in with_vegetables(rows, basil, fruit=False)} - {"Basil"}
    assert vegetables < edible and len(vegetables) > 100
    assert {"Tomato", "Rhubarb", "Zucchini"} <= vegetables
    assert not {"Blueberry", "Strawberry", "Watermelon", "Hosta"} & vegetables


def test_long_lists_fold_away(client):
    """Every picked plant is still on the page, but only 20 rows before the fold."""
    names = pd.read_csv(ROOT / "data" / "plants.csv")["common_name"].tolist()[:50]
    year = run_callbacks(client, "Portland", names, only="year.children")["year.children"]
    assert str(year).count("'plant-row'") == 50
    assert "Show all 50 plants" in text_of(year)
    assert "Show all" not in text_of(run_callbacks(client, "Portland", [], only="year.children")["year.children"])


def test_export(client):
    def lines(city, plants):
        return run_callbacks(client, city, plants, only="export-download.data")["export-download.data"]["content"].strip().splitlines()
    assert len(lines("Portland", ["Broccoli"])) == 3  # header, spring, fall
    assert "choose early varieties and protect" in lines("Astoria", ["Tomato"])[1]
    # Before anything is picked, it exports the plants on the page
    assert len(lines("Portland", [])) > 20


# ── Weather ───────────────────────────────────────────────────────────────────
def test_watering_labels():
    """Winter weeks must not ask for watering, even dry ones."""
    from dashboard.callbacks.weather import watering_label
    assert watering_label("Irrigation needed", 7, 0.2) == ("water", "dry")
    assert watering_label("Light irrigation needed", 7, 0.7) == ("water lightly", "light")
    assert watering_label("No irrigation needed", 7, 1.2) == ("enough", "enough")
    # Shown as 1.0, and the briefing says "No watering", so the bar must agree
    assert watering_label("Light irrigation needed", 7, 0.96) == ("enough", "enough")
    for month in (11, 12, 1, 2):
        assert watering_label("Irrigation needed", month, 0.0) == ("not needed", "enough")


def test_weather_has_numbers(client):
    results = run_callbacks(client, "Bend", [])
    assert len(re.findall(r"-?\d+°", text_of(results["ten-days.children"]))) >= 12
    assert "Rain, last" in text_of(results["rain.children"])


@pytest.mark.parametrize("city", CITIES)
def test_freeze_note_is_true(client, city):
    """The note's dates and "9 years out of 10" hold against the years themselves,
    and the year band shades from the same fall date."""
    import duckdb
    con = duckdb.connect("data/weather.db", read_only=True)
    safe, spring, fall = con.execute("""
        SELECT late_spring_frost, avg_last_freeze_10yr, avg_first_freeze FROM frost_dates WHERE city = ?""", [city]).fetchone()
    springs = con.execute("""
        SELECT COALESCE(MAX(DAYOFYEAR(date)) FILTER (MONTH(date) <= 6 AND temp_min <= 32), 1)
        FROM temp_soil_historical WHERE city = ? AND YEAR(date) < ? GROUP BY YEAR(date)
        HAVING MAX(date) = MAKE_DATE(YEAR(date), 12, 31) ORDER BY YEAR(date) DESC LIMIT 30""", [city, safe.year]).fetchall()
    con.close()
    passed = sum(last <= safe.timetuple().tm_yday for last, in springs)
    assert len(springs) == 30 and 26 <= passed <= 28

    results = run_callbacks(client, city, [])
    note = text_of(results["frost-note.children"])
    for words in (f"Over the last 30 years, {city}'s last spring freeze came by {safe:%B} {safe.day} in 9 years out of 10.",
                  f"The average date over the last 10 years is {spring:%B} {spring.day}, but",
                  "In about half of the last 30 years, Astoria had no fall freeze before January 1." if city == "Astoria" else
                  f"The first fall freeze averages {fall:%B} {fall.day}, also over 30 years."):
        assert words in note
    # Astoria's fall average would count 14 falls with no freeze as December 31
    year = results["year.children"]
    assert (f"{fall:%b} {fall.day}" in text_of(year)) == (city != "Astoria")
    assert ("averages" in note) == (city != "Astoria")
    assert str(year).count("'frost-likely'") == (1 if city == "Astoria" else 2)


def test_briefing_without_a_fall_freeze_date():
    from dashboard.almanac import frost_sentence, share_of_years
    astoria = ("Astoria", date(2026, 3, 19), None, 30, 14)
    none = "In about half of the last 30 years, Astoria had no fall freeze before January 1."
    assert frost_sentence(astoria, date(2026, 2, 1))[0] == "Frost stays likely until about March 19."
    assert frost_sentence(astoria, date(2026, 6, 1))[0] == f"Spring frost has usually passed. {none}"
    assert frost_sentence(astoria, date(2026, 11, 30))[0] == none
    # In December the note beside it still gives the share, and the frost ahead is this winter's
    assert frost_sentence(astoria, date(2026, 12, 24))[0] == "Frost stays likely until about March 19."
    assert [share_of_years(n, 30) for n in (11, 14, 20, 30)] == ["about a third", "about half", "about two-thirds", "all"]


def test_only_freezing_lows_are_shaded(client):
    seen = set()
    for city in CITIES:
        days = run_callbacks(client, city, [], only="ten-days.children")["ten-days.children"][2]["props"]["children"]
        for column in days:
            low = column["props"]["children"][3]["props"]
            assert (low["className"] == "low freezing") == (int(text_of(low["children"]).rstrip("°")) <= 32)
            seen.add(low["className"])
    assert "low" in seen


def test_old_forecast_never_poses_as_current(client, monkeypatch):
    """If the weather API is down after a deploy, the app only has the old
    forecast from Git. The page must say so, not show old weeks as new."""
    pretend(monkeypatch, date.today() + timedelta(days=90))
    results = run_callbacks(client, "Portland", [])
    assert "no recent rain data" in text_of(results["rain.children"])
    assert "no forecast" in text_of(results["ten-days.children"])
    assert "inches of rain" not in text_of(results["briefing.children"])


def test_partly_old_forecast_gives_no_rain_total(client, monkeypatch):
    """Some recent days and no newer ones: a total would leave rain out."""
    import duckdb
    last = duckdb.connect("data/weather.db", read_only=True).execute("SELECT MAX(date)::DATE FROM six_weeks_weather").fetchone()[0]
    pretend(monkeypatch, last + timedelta(days=5))
    text = text_of(run_callbacks(client, "Portland", [], only="briefing.children")["briefing.children"])
    assert "inches of rain" not in text and "more should fall" not in text


def test_briefing_and_rain_chart_cover_the_same_weeks(client, monkeypatch, tmp_path):
    """The briefing once counted days the chart left out. Each pretend day gets the
    forecast it would have, going by the ingest script. Always five weeks, whatever the day."""
    import shutil
    import duckdb
    from dashboard import helpers
    from dashboard.planting_status import day as short_day
    db = str(tmp_path / "weather.db")
    shutil.copy("data/weather.db", db)
    monkeypatch.setattr(helpers, "get_con", lambda: duckdb.connect(db))
    wednesday = next(d for d in (date(THIS_YEAR, 12, 1) + timedelta(days=n) for n in range(7)) if d.weekday() == 2)
    past = int(re.search(r"past_days=(\d+)", (ROOT / "scripts" / "ingest_forecast.py").read_text(encoding="utf-8"))[1])
    # Wednesday to the next Tuesday, so the window rolls over on the Monday
    for today in [wednesday + timedelta(days=n) for n in range(7)]:
        con = duckdb.connect(db)
        con.execute("DELETE FROM six_weeks_weather")
        con.execute("DELETE FROM irrigation_tracker")
        # A different amount each day, so a day too many or too few changes the total
        con.execute("""INSERT INTO six_weeks_weather BY NAME
            SELECT 'Portland' AS city, ?::DATE + n::INTEGER AS date, 50 AS temp_max, 40 AS temp_min,
                   0.1 + 0.013 * (n + 40) AS precipitation FROM range(?, 10) t(n)""", [today, -past])
        con.execute("""INSERT INTO irrigation_tracker BY NAME
            SELECT city, DATE_TRUNC('week', date) AS week_start, SUM(precipitation) AS total_rainfall,
                   'No irrigation needed' AS irrigation_status FROM six_weeks_weather GROUP BY ALL""")
        con.close()
        pretend(monkeypatch, today)
        monday = today - timedelta(days=today.weekday())
        start = monday - timedelta(weeks=4)
        days = [n for n in range(-past, 10) if start <= today + timedelta(days=n) < monday + timedelta(days=7)]
        total = sum(0.1 + 0.013 * (n + 40) for n in days)

        briefing = text_of(run_callbacks(client, "Portland", [], only="briefing.children")["briefing.children"])
        assert f"{total:.1f} inches of rain in the five weeks since {start:%B} {start.day}" in briefing, today
        title, _, bars, labels = run_callbacks(client, "Portland", [], only="rain.children")["rain.children"]
        assert text_of(title) == "Rain, last five weeks"
        starts = [text_of(label["props"]["children"][0]) for label in labels["props"]["children"]]
        assert starts == [short_day(start + timedelta(weeks=n)) for n in range(5)]
        inches = [float(text_of(bar["props"]["children"][0])) for bar in bars["props"]["children"][1:]]
        assert abs(sum(inches) - total) <= 0.251  # each bar is rounded


# ── Sun and soil ──────────────────────────────────────────────────────────────
def test_charts_label_their_lines(client):
    """There's no legend, so a line without its label means nothing."""
    results = run_callbacks(client, "Portland", [])
    for chart, lines in [("daylight-figure", 4), ("temperature-figure", 3)]:
        figure = results[f"{chart}.data"]
        labels = {note["text"] for note in figure["layout"]["annotations"]}
        assert len(figure["data"]) == lines
        assert {trace["name"] for trace in figure["data"]} <= labels
    assert "hours" in results["sun-today.children"]


# ── Footer ────────────────────────────────────────────────────────────────────
def test_credits(client):
    """Both data providers require a credit with a link."""
    layout = str(tab(client))
    for link in ["https://open-meteo.com", "https://sunrisesunset.io", "https://creativecommons.org/licenses/by/4.0/",
                 "https://extension.oregonstate.edu", "https://www.uidaho.edu/extension", "https://github.com/dabfisher/oregon-garden-dashboard"]:
        assert link in layout


# ── How this works ────────────────────────────────────────────────────────────
def test_about_page(client):
    page = client.get("/about").get_data(as_text=True)
    for part in ["Known limits", "The planner", "No gardener", "PLANTING_RULES.md", "https://open-meteo.com", "https://sunrisesunset.io"]:
        assert part in page
    assert "/about" in str(tab(client))


# ── °F and °C ─────────────────────────────────────────────────────────────────
def test_temperatures_agree_about_freezing():
    from dashboard.units import both, degrees, fill, temp
    assert [temp(f, "C") for f in (32, 50, 14, 32.4, 32.6, 31.4)] == ["0°C", "10°C", "-10°C", "0°C", "1°C", "-1°C"]
    assert temp(49.6) == "50°F"
    # 0°C and below in one unit is 32°F and below in the other, so shading fits both
    assert all((degrees(f / 10, "C") <= 0) == (degrees(f / 10) <= 32) for f in range(-200, 1200))
    assert fill("From {temp:45F} to {temp:60F}", "C") == "From 7°C to 16°C"
    assert both("{temp:50F}") == '<span class="in-f">50°F</span><span class="in-c">10°C</span>'


OTHER = {"F": "°C", "C": "°F"}


@pytest.mark.parametrize("unit", ["F", "C"])
@pytest.mark.parametrize("month", [5, 12])
def test_only_one_unit_on_the_page(client, monkeypatch, unit, month):
    """Every word the callbacks write, with its hover text and what a screen reader hears."""
    today = date.today()
    pretend(monkeypatch, today.replace(month=month, day=20))
    results = run_callbacks(client, "Bend", ["Tomato", "Lettuce", "Garlic"], unit=unit)
    page = str({name: value for name, value in results.items() if name != "page.children"})  # that has the control in it
    assert OTHER[unit] not in page
    assert {"F": "°F", "C": "°C"}[unit] in str(results["year.children"])


def test_celsius_reaches_the_forecast_the_charts_and_the_export(client):
    seen = {unit: run_callbacks(client, "Portland", ["Tomato"], unit=unit) for unit in "FC"}
    from dashboard.units import degrees, exact
    con = duckdb.connect(str(ROOT / "data" / "weather.db"), read_only=True)
    ideal, = con.execute("SELECT ideal_temp_min_f FROM plants WHERE common_name = 'Tomato'").fetchone()
    con.close()
    for unit in "FC":
        table = pd.read_csv(StringIO(seen[unit]["export-download.data"]["content"]))
        assert set(table["Temperature Unit"]) == {f"°{unit}"} and set(table["Ideal Min"]) == {degrees(ideal, unit)}
        high = seen[unit]["temperature-figure.data"]["data"][0]
        assert all(text.endswith(f"°{unit}") for text in high["customdata"])
    ranges = [seen[u]["temperature-figure.data"]["layout"]["yaxis"]["range"] for u in "FC"]
    assert [exact(f, "C") for f in ranges[0]] == pytest.approx(ranges[1])


def test_unit_is_saved_and_shared(client):
    from dashboard.saved_plan import clean, from_link, to_link
    assert open_tab(client, saved={"version": 3, "unit": "C"})[1]["unit"] == "C"
    for old in ({"version": 2, "city": "Bend"}, {"unit": "kelvin"}, None):
        assert open_tab(client, saved=old)[1]["unit"] == "F"
    plan = clean({"city": "Bend", "unit": "C"}, CITIES, PLANT_IDS)
    link = to_link(plan, PLANT_IDS)
    assert "&t=c&v=5" in link and clean(from_link(link, CITIES, PLANT_IDS), CITIES, PLANT_IDS) == plan
    # A link decides for itself, and an old one is in °F
    assert open_tab(client, saved={"unit": "F"}, query=link)[1]["unit"] == "C"
    page, opened = open_tab(client, saved={"unit": "C"}, query="?city=bend&bed=4x8&v=2")
    assert opened["unit"] == "F" and "replaced" not in text_of(page)


def test_guides_follow_the_unit(client):
    from dashboard import guides, layout
    guide = {"title": "A", "group": "Water", "summary": "B", "checked": date(2026, 12, 24), "slug": "a", "text": "Above {temp:50F}."}
    assert "Above 10°C." in str(layout.guide_page(guide, "C")) and "Above 50°F." in str(layout.guide_page(guide, "F"))
    for path in guides.FOLDER.glob("*.md"):
        assert not re.search(r"°\s?[FC]\b|\d degrees", path.read_text(encoding="utf-8")), f"write temperatures as {{temp:50F}} in {path.name}"
    for unit in "FC":
        page = open_tab(client, GUIDE, saved={"unit": unit})[0]
        assert OTHER[unit] not in text_of(page[1:]) and "{temp" not in str(page)
    reply = client.post("/_dash-update-component", json={
        "output": "guide-text.children", "outputs": {"id": "guide-text", "property": "children"},
        "inputs": [{"id": "unit-store", "property": "data", "value": "C"}],
        "state": [{"id": "opened", "property": "data", "value": {"path": GUIDE}}], "changedPropIds": ["unit-store.data"]})
    assert reply.status_code == 200 and "raised bed" in reply.get_json()["response"]["guide-text"]["children"]


def test_about_holds_both_units(client):
    html = client.get("/about").get_data(as_text=True).split("<body>")[1]
    assert '<span class="in-f">45°F</span><span class="in-c">7°C</span>' in html
    rest = re.sub(r'<span class="in-[fc]">.*?</span>|<button.*?</button>', "", html)
    assert re.findall(r"°[FC]", rest) == ["°F", "°C"]  # the sentence that explains the switch
