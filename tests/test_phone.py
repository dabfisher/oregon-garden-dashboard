"""Opens each tab 375px wide in real browsers: nothing may scroll sideways, and no
text may be smaller than 12px. Also checks that a saved plan comes back, that a
change is saved, and that a second open tab picks it up. A second test checks a
desktop window.

Each runs in three engines: Chromium (Chrome and Edge, using the one already on the
computer), Firefox, and WebKit, which is what Safari is built on. That isn't the same
as a real phone: there's no touch, no iOS and no small screen.
Get the last two once with `python -m playwright install firefox webkit`, and run
`python scripts/model.py` first.
"""

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest
from playwright.sync_api import Error, sync_playwright

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from dashboard.theme import DARK, LIGHT  # noqa: E402

SERVER = r'''
import sys
sys.path.insert(0, sys.argv[1])
from dashboard.app import app

@app.server.route("/phone-frame")
def frame():
    return """<script>
    localStorage.setItem("garden-plan", JSON.stringify({version: 3, city: "Bend", plants: ["Brussels Sprouts", "Tomato"],
        bed: {width: 4, length: 8, mode: "out", counts: {Tomato: 2}}}));
    const saved = () => JSON.parse(localStorage.getItem("garden-plan"));
    const ACCENTS = """ + sys.argv[3] + """;
    </script>
    <iframe id=f src="/" style="width:375px;height:812px;border:0"></iframe>
    <iframe id=planner src="/planner" style="width:375px;height:812px;border:0"></iframe>
    <iframe id=about src="/about" style="width:375px;height:812px;border:0"></iframe>
    <iframe id=guides src="/guides" style="width:375px;height:812px;border:0"></iframe>
    <iframe id=guide src="/guides/watering-drip-sprinklers-hand" style="width:375px;height:812px;border:0"></iframe><script>
    const inside = id => document.getElementById(id).contentDocument;
    const started = Date.now();
    const timer = setInterval(() => {
        const doc = document.getElementById("f").contentDocument;
        const charts = [...doc.querySelectorAll(".js-plotly-plot")]
            .filter(c => c.data && c.data.length && c.querySelector(".main-svg")).length;
        const rows = doc.querySelectorAll("#plant-grid .ag-row").length;
        const ready = charts === 2 && rows > 0 && doc.querySelector("#briefing p")
            && inside("planner").querySelector(".block") && inside("guides").querySelector(".guide-list")
            && inside("guide").querySelector(".guide-text table");
        if (!ready && Date.now() - started < 40000) return;
        clearInterval(timer);
        const loaded = Date.now();
        const measure = setInterval(() => {
            // The grid sizes its columns just after it appears, so give it time
            const grid = doc.querySelector("#plant-grid .ag-center-cols-viewport");
            const gridHidden = grid ? grid.scrollWidth - grid.clientWidth : -1;
            if (Date.now() - loaded < (gridHidden > 1 ? 10000 : 1500)) return;
            clearInterval(measure);
            const measured = {};
            for (const id of ["f", "planner", "about", "guides", "guide"]) {
                const page = inside(id), all = [...page.querySelectorAll("body *")];
                const bottom = part => page.querySelector(part).getBoundingClientRect().bottom;
                const tabs = [...page.querySelectorAll(".masthead nav a")].map(a => a.getBoundingClientRect().top);
                measured[id] = {
                    width: page.documentElement.scrollWidth,
                    oneLine: Math.abs(bottom(".theme-control") - bottom(".masthead-date")) < 6
                        && Math.abs(bottom(".unit-control") - bottom(".masthead-name")) < 6 && Math.max(...tabs) - Math.min(...tabs) < 2,
                    wide: all.filter(e => e.getBoundingClientRect().right > 376 && !e.closest("#plant-grid, svg"))
                        .map(e => e.id || e.className).slice(0, 5),
                    small: all.filter(e => [...e.childNodes].some(n => n.nodeType === 3 && n.textContent.trim())
                            && e.getClientRects().length && parseFloat(page.defaultView.getComputedStyle(e).fontSize) < 12)
                        .map(e => e.textContent.slice(0, 30)).slice(0, 5),
                    colored: all.filter(e => [...e.childNodes].some(n => n.nodeType === 3 && n.textContent.trim())).filter(e => {
                        const look = page.defaultView.getComputedStyle(e);
                        return ACCENTS.includes(e.closest("svg") ? look.fill : look.color);
                    }).map(e => e.textContent.slice(0, 30)).slice(0, 5),
                };
            }
            const back = {picked: doc.getElementById("picked-plants").textContent,
                          city: doc.getElementById("city-dropdown").textContent, plan: saved()};
            inside("planner").body.dataset.old = "yes";  // gone once that tab reloads
            doc.getElementById("clear-button").click();
            const changed = Date.now();
            const change = setInterval(() => {
                const other = inside("planner");
                const reloaded = other.body && !other.body.dataset.old && Boolean(other.querySelector(".block"));
                if (!(reloaded && saved().plants.length === 0) && Date.now() - changed < 20000) return;
                clearInterval(change);
                const after = saved();
                // Type a new width in the Planner tab, the way React expects it
                const width = other.getElementById("bed-width"), view = other.defaultView;
                Object.getOwnPropertyDescriptor(view.HTMLInputElement.prototype, "value").set.call(width, "6");
                width.dispatchEvent(new view.Event("input", {bubbles: true}));
                // Add a plant, then change a count straight away. Neither may undo the other.
                view.dash_clientside.set_props("add-plant", {value: "Dahlia"});
                const type = (plant, text) => {
                    const box = [...other.querySelectorAll(".bed-rows li")].find(li => li.textContent.includes(plant)).querySelector("input");
                    Object.getOwnPropertyDescriptor(view.HTMLInputElement.prototype, "value").set.call(box, text);
                    box.dispatchEvent(new view.Event("input", {bubbles: true}));
                };
                type("Basil", "9");
                [...other.querySelectorAll("#spacing input")][1].click();
                other.querySelector("[data-pick-theme=dark]").click();
                // The first tab reloads because the bed changed, so it shows the saved theme from the start
                const drawn = () => {
                    const page = inside("f"), look = e => e && page.defaultView.getComputedStyle(e);
                    return [look(page.body)?.backgroundColor, look(page.querySelector("#temperature-chart .js-line"))?.stroke];
                };
                setTimeout(() => type("Onion", "1500"), 700);  // too many, so it stays 9
                const send = (dark, about, themes) => { window.result = {
                    ready: Boolean(ready), pages: measured, gridHidden: gridHidden, back: back, after: after,
                    reloaded: reloaded, drawn: dark, about: about, switched: drawn(), theme: themes, bed: saved().bed, added: saved().plants, help: inside("planner").getElementById("count-help").textContent, squares: inside("planner").getElementById("bed-squares").textContent}; };
                // Then back to light, which redraws the charts without a reload
                setTimeout(() => {
                    const from = Date.now(), wait = (done, next) => {
                        const timer = setInterval(() => {
                            if (!done() && Date.now() - from < 12000) return;
                            clearInterval(timer);
                            next();
                        }, 100);
                    };
                    wait(() => drawn()[1], () => {
                        const dark = drawn(), page = inside("about");
                        const about = page.defaultView.getComputedStyle(page.body).backgroundColor;
                        const themes = [saved().theme, other.documentElement.dataset.theme, page.documentElement.dataset.theme];
                        // A page opened from scratch must start in the saved theme
                        document.getElementById("about").onload = () => {
                            // The choice too: on a device set to dark, Auto looks the same
                            const {theme, choice} = inside("about").documentElement.dataset;
                            themes.push(theme, choice);
                            inside("f").querySelector("[data-pick-theme=light]").click();
                            wait(() => drawn()[1] !== dark[1], () => send(dark, about, themes));
                        };
                        page.location.reload();
                    });
                }, 1500);
            }, 200);
        }, 200);
    }, 200);</script>"""

app.run(port=int(sys.argv[2]))
'''


def rgb(color):
    return f"rgb({', '.join(str(int(color[i:i + 2], 16)) for i in (1, 3, 5))})"


ACCENTS = [rgb(colors[name]) for colors in (LIGHT, DARK) for name in ("frost", "soil", "outside")]


def wait_for(check, seconds):
    end = time.time() + seconds
    while time.time() < end:
        if check():
            return True
        time.sleep(0.2)
    return False


def answers(port):
    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


@pytest.fixture(scope="module")
def address(app_folder):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    # WEB_CONCURRENCY=2 skips the startup rebuild, forecast refresh and scheduler
    server = subprocess.Popen(
        [sys.executable, "-c", SERVER, str(ROOT), str(port), json.dumps(ACCENTS)],
        cwd=app_folder, env={**os.environ, "WEB_CONCURRENCY": "2"},
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        assert wait_for(lambda: answers(port), 30), "the app didn't start"
        yield f"http://127.0.0.1:{port}"
    finally:
        server.terminate()
        server.wait(10)


def launch(playwright, engine):
    if engine != "chromium":
        return getattr(playwright, engine).launch()
    try:
        return playwright.chromium.launch(channel="chrome")
    except Error:
        return playwright.chromium.launch(channel="msedge")


@pytest.fixture(scope="module", params=["chromium", "firefox", "webkit"])
def browser(request):
    with sync_playwright() as playwright:
        try:
            opened = launch(playwright, request.param)
        except Error as error:
            # GitHub's machines have all three, so a skip there would hide a lost check
            assert not os.environ.get("CI"), error
            pytest.skip(f"{request.param} isn't installed: python -m playwright install {request.param}")
        yield opened
        opened.close()


def test_page_fits_and_reads_on_a_phone(address, browser):
    window, errors = browser.new_page(), []
    window.on("pageerror", lambda error: errors.append(str(error)))
    window.goto(f"{address}/phone-frame")
    try:
        window.wait_for_function("window.result", timeout=110000)  # its own waits add up to 96 seconds at most
    except Error:
        pytest.fail(f"the page never finished its checks. Its errors: {errors}")
    page = window.evaluate("window.result")
    window.context.close()
    assert page["ready"], "the page didn't finish loading"
    assert len(page["pages"]) == 5
    for name, found in page["pages"].items():
        assert found["width"] <= 375, f"{name} is too wide: {found}"
        assert found["wide"] == [], f"{name} is cut off on the right: {found['wide']}"
        assert found["oneLine"], f"{name}: the tabs, the theme and the date, or the unit and the name, don't share a line"
        assert found["colored"] == [], f"{name} has words in an accent color: {found['colored']}"
        assert found["small"] == [], f"{name} has text smaller than 12px: {found['small']}"
    # Chrome on Linux rounds the column widths up by 1px
    assert 0 <= page["gridHidden"] <= 1, f"{page['gridHidden']}px of the plant picker is cut off"

    plan = {"version": 3, "city": "Bend", "plants": ["Brussels Sprouts", "Tomato"], "bed": {"width": 4, "length": 8, "mode": "out", "counts": {"Tomato": 2}}}
    assert page["back"]["plan"] == plan, "opening the page changed the saved plan"
    assert page["back"]["city"].strip() == "Bend" and page["back"]["picked"] == "Picked: Brussels sprouts and tomato."
    assert page["after"] == {**plan, "plants": []}, "clearing the plants wasn't saved"
    assert page["reloaded"], "the second tab kept its old plan"
    assert page["bed"] == {"width": 6, "length": 8, "mode": "up", "counts": {"Tomato": 2, "Basil": 9}}, "a change to the bed was lost"
    assert len(page["added"]) == 19 and page["added"][-1] == "Dahlia"
    assert page["help"].endswith("Onion is still 9.")
    assert page["squares"] == "48 squares"
    assert page["theme"] == ["dark"] * 5, "the theme wasn't saved, shown, passed on to another open tab, or kept after a reload"

    high = "ink"  # the temperature chart's first line
    assert page["about"] == rgb(DARK["ground"]), "another open tab isn't drawn in the dark colors"
    assert page["drawn"] == [rgb(DARK["ground"]), rgb(DARK[high])], "a reload lost the dark colors"
    assert page["switched"] == [rgb(LIGHT["ground"]), rgb(LIGHT[high])], "the page or its charts didn't switch back"


def test_planner_on_a_desktop(address, browser):
    """The bed stays in view beside a long list, and a plan from before the spacing change opens well."""
    context = browser.new_context(viewport={"width": 1280, "height": 800})
    page, errors = context.new_page(), []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.goto(f"{address}/about")
    page.evaluate("""localStorage.setItem("garden-plan", JSON.stringify({city: "Bend",
        plants: ["Basil", "Beet", "Broccoli", "Carrot", "Garlic", "Kale", "Lettuce", "Onion", "Pea", "Pepper", "Potato", "Radish",
                 "Spinach", "Sweet Corn", "Thyme", "Tomato"], bed: {width: 4, length: 8, counts: {Carrot: 3}}}))""")

    page.goto(f"{address}/planner")
    page.wait_for_selector(".block")
    count = page.locator(".bed-rows li", has_text="Carrot").locator("input")
    assert count.input_value() == "16"
    assert page.locator(".link-notice").inner_text().endswith("each count was reset to fill its space once.")
    page.wait_for_function("JSON.parse(localStorage.getItem('garden-plan')).version === 3")
    page.reload()
    page.wait_for_selector(".block")
    assert page.locator(".link-notice").count() == 0, "the note about the counts is shown once"

    count.fill("40")
    page.wait_for_function("document.querySelector('.block[title=\"Carrot, 8\"]')")
    page.get_by_text("Grow up: on a trellis").click()
    page.wait_for_selector(".trellis")
    chosen = page.locator("#spacing .selected")
    look = chosen.evaluate("e => [e.innerText.trim(), getComputedStyle(e).fontWeight, getComputedStyle(e).color, getComputedStyle(document.body).color]")
    assert look[:2] == ["Grow up: on a trellis", "600"] and look[2] == look[3], "the choice should be bold ink"

    page.locator(".bed-rows li").last.scroll_into_view_if_needed()
    page.evaluate("window.scrollTo(0, document.querySelector('.bed-rows').getBoundingClientRect().bottom + scrollY - 600)")
    page.wait_for_timeout(200)
    box = page.locator(".bed-grid").bounding_box()
    assert box["y"] >= 0 and box["y"] + box["height"] <= 800, f"the bed scrolled out of view: {box}"
    assert page.evaluate("document.documentElement.scrollWidth") <= 1280
    assert errors == []
    context.close()


def test_guides_and_the_pages_they_link(address, browser):
    """A guide links to the rain, which is far down a page that fills in late."""
    context = browser.new_context(viewport={"width": 1280, "height": 800})
    page, errors = context.new_page(), []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.goto(f"{address}/")
    page.wait_for_selector("#rain a")
    page.click("#rain a")
    page.wait_for_selector(".guide h1")
    page.wait_for_function("document.title.startsWith('Watering')")
    note = page.locator(".guide blockquote").first.bounding_box()
    assert note["x"] > page.locator(".guide-text").bounding_box()["width"], "the note isn't in the margin"
    assert page.evaluate("localStorage.getItem('garden-plan')") is None, "reading a guide saved a plan"
    page.click(".guide a[href='/#rain']")
    page.wait_for_selector("#temperature-chart .main-svg")
    page.wait_for_function("Math.abs(document.querySelector('#rain').getBoundingClientRect().top) < 40")

    page.goto(f"{address}/planner")
    page.click(".note a")
    page.wait_for_selector(".guide h1")
    page.goto(f"{address}/guides/no-such-guide")
    assert "no guide at that address" in page.locator("[role=status]").inner_text()
    assert errors == []
    context.close()


def test_celsius(address, browser):
    """°C on every page, after a reload, in a second tab, and in a shared link."""
    context = browser.new_context(viewport={"width": 1280, "height": 800})
    page, errors = context.new_page(), []
    page.on("pageerror", lambda error: errors.append(str(error)))
    # The words on the page, without the control that names both units
    words = """() => [...document.querySelectorAll("main, .page > section, .page > div")].map(e => e.innerText).join(" ")"""

    page.goto(f"{address}/")
    other = context.new_page()
    other.goto(f"{address}/")
    for tab in (page, other):
        tab.wait_for_selector(".soil-peak")
    assert "°F" in page.evaluate(words) and "°C" not in page.evaluate(words)
    page.get_by_role("button", name="Celsius").click()
    for tab in (page, other):
        tab.wait_for_function("document.querySelector('.soil-peak').innerText.includes('°C') && document.querySelector('#ten-days').innerText.includes('°C')")
        assert "°F" not in tab.evaluate(words)
        assert tab.get_by_role("button", name="Celsius").get_attribute("aria-pressed") == "true"
    for path, ready in [("/", ".soil-peak"), ("/planner", ".block"), ("/guides", ".guide-list"),
                        ("/guides/watering-drip-sprinklers-hand", ".guide-text"), ("/about", ".about main")]:
        page.goto(address + path)
        page.wait_for_selector(ready)
        page.wait_for_function("document.querySelector('[data-pick-unit=C]').getAttribute('aria-pressed') === 'true'")
        shown = page.evaluate(words).replace("°F or °C", "")
        assert "°F" not in shown and (path not in ("/", "/about") or "°C" in shown), path
    page.get_by_role("button", name="Fahrenheit").click()
    assert "45°F" in page.evaluate(words) and "7°C" not in page.evaluate(words)
    assert "unit" not in page.evaluate("JSON.parse(localStorage.getItem('garden-plan') || '{}')")
    context.close()

    # Someone else opens the link: a fresh browser, with nothing saved
    context = browser.new_context(viewport={"width": 1280, "height": 800})
    page = context.new_page()
    page.goto(f"{address}/?city=bend&plants=1&bed=4x8&t=c&v=3")
    page.wait_for_function("document.querySelector('.soil-peak')?.innerText.includes('°C')")
    page.wait_for_function("JSON.parse(localStorage.getItem('garden-plan'))?.unit === 'C'")
    page.reload()
    page.wait_for_selector(".soil-peak")
    assert "°F" not in page.evaluate(words)
    assert page.evaluate("document.documentElement.dataset.unit") == "C"
    context.close()
    assert errors == []


def test_celsius_clicked_while_the_page_opens(address, browser):
    """On a slow connection the reply, built from the old plan, used to undo the click."""
    context = browser.new_context(viewport={"width": 1280, "height": 800})
    page = context.new_page()
    page.goto(f"{address}/about")
    page.evaluate("""localStorage.setItem("garden-plan", JSON.stringify({version: 3, city: "Bend", plants: ["Tomato"],
        bed: {width: 4, length: 8, mode: "out", counts: {}}}))""")

    held = []  # the request that opens the page, kept waiting until after the click

    def hold(route):
        if "opened.data" in (route.request.post_data or ""):
            held.append(route)
        else:
            route.continue_()

    page.route("**/_dash-update-component*", hold)
    page.goto(f"{address}/planner")
    page.get_by_role("button", name="Celsius").click()
    for _ in range(200):
        if not held:
            page.wait_for_timeout(50)
    assert held, "the request that opens the page wasn't seen"
    assert page.locator(".block").count() == 0, "the page had already opened, so this proves nothing"
    held.pop().continue_()
    page.wait_for_selector(".block")
    page.locator("#bed-width").fill("5")
    page.wait_for_function("JSON.parse(localStorage.getItem('garden-plan')).bed.width === 5")
    assert page.evaluate("[JSON.parse(localStorage.getItem('garden-plan')).unit, document.documentElement.dataset.unit]") == ["C", "C"]
    context.close()
