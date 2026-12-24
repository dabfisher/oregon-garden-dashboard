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

import csv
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
from dashboard.saved_plan import to_link  # noqa: E402
from dashboard.theme import DARK, LIGHT  # noqa: E402

SERVER = r'''
import sys
sys.path.insert(0, sys.argv[1])
from dashboard.app import app

@app.server.route("/phone-frame")
def frame():
    return """<script>
    localStorage.setItem("garden-plan", JSON.stringify({version: 4, city: "Bend", plants: ["Brussels Sprouts", "Tomato"],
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
                const width = other.querySelector("input.bed-width, .bed-width input"), view = other.defaultView;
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
                [...other.querySelectorAll(".grow input")][1].click();
                other.querySelector("[data-pick-theme=dark]").click();
                // The first tab reloads because the bed changed, so it shows the saved theme from the start
                const drawn = () => {
                    const page = inside("f"), look = e => e && page.defaultView.getComputedStyle(e);
                    return [look(page.body)?.backgroundColor, look(page.querySelector("#temperature-chart .js-line"))?.stroke];
                };
                setTimeout(() => type("Onion", "1500"), 700);  // too many, so it stays 9
                const send = (dark, about, themes) => { window.result = {
                    ready: Boolean(ready), pages: measured, gridHidden: gridHidden, back: back, after: after,
                    reloaded: reloaded, drawn: dark, about: about, switched: drawn(), theme: themes, bed: saved().beds[0], added: saved().plants, help: inside("planner").querySelector(".count-help").textContent, squares: inside("planner").querySelector(".bed-squares").textContent}; };
                // Then back to light, which redraws the charts without a reload
                setTimeout(() => {
                    // Each wait gets its own time: a busy computer can take a while to reload five pages
                    const wait = (done, next) => {
                        const from = Date.now(), timer = setInterval(() => {
                            if (!done() && Date.now() - from < 30000) return;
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
                            const light = () => inside("f").querySelector("[data-pick-theme=light]");
                            wait(() => light() && drawn()[1], () => {
                                light().click();
                                wait(() => drawn()[1] !== dark[1], () => send(dark, about, themes));
                            });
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


def plant_ids(*names):
    with open(ROOT / "data" / "plants.csv", encoding="utf-8", newline="") as file:
        ids = {row["common_name"]: row["plant_id"] for row in csv.DictReader(file)}
    return [ids[name] for name in names]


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

    plan = {"city": "Bend", "plants": ["Brussels Sprouts", "Tomato"]}
    bed = {"width": 4, "length": 8, "mode": "out", "counts": {"Tomato": 2}}
    assert page["back"]["plan"] == {**plan, "version": 4, "bed": bed}, "opening the page changed the saved plan"
    assert page["back"]["city"].strip() == "Bend" and page["back"]["picked"] == "Picked: Brussels sprouts and tomato."
    assert page["after"] == {**plan, "version": 5, "plants": [], "beds": [{"name": "Bed 1", **bed}]}, "clearing the plants wasn't saved"
    assert page["reloaded"], "the second tab kept its old plan"
    assert page["bed"] == {"name": "Bed 1", "width": 6, "length": 8, "mode": "up", "counts": {"Tomato": 2, "Basil": 9}}, "a change to the bed was lost"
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
    page.wait_for_function("JSON.parse(localStorage.getItem('garden-plan')).version === 5")
    page.reload()
    page.wait_for_selector(".block")
    assert page.locator(".link-notice").count() == 0, "the note about the counts is shown once"

    count.fill("40")
    page.wait_for_function("document.querySelector('.block[title=\"Carrot, 8\"]')")
    page.get_by_text("Grow up: on a trellis").click()
    page.wait_for_selector(".trellis")
    chosen = page.locator(".grow .selected")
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


def test_moving_plants(address, browser):
    """Tap to move, cancel, a square that can't take it, the keyboard, a reload, two tabs and a link."""
    context = browser.new_context(viewport={"width": 1280, "height": 900})
    context.add_init_script("""if (!localStorage.getItem("garden-plan")) localStorage.setItem("garden-plan", JSON.stringify({version: 3,
        city: "Portland", plants: ["Broccoli", "Tomato"], bed: {width: 4, length: 8, mode: "out", counts: {Tomato: 1, Broccoli: 1}}}))""")
    page, errors = context.new_page(), []
    page.on("pageerror", lambda error: errors.append(str(error)))
    place = "(p => p.beds?.[0] ?? p.bed)(JSON.parse(localStorage.getItem('garden-plan'))).at?.Tomato?.map(String).join(' ') ?? ''"
    tomato, status = page.locator(".block[data-plant=Tomato]"), page.locator(".bed-status")

    def square(row, col):
        return page.locator(f".square[data-row='{row}'][data-col='{col}']")

    page.goto(f"{address}/planner")  # an older plan, so nothing has been moved
    tomato.wait_for()
    assert page.locator(".block.placed").count() == 0 and not page.locator(".auto-arrange").is_visible()

    # Tapping the block again, or Escape, leaves it where it was
    for stop in (lambda: tomato.click(), lambda: page.keyboard.press("Escape")):
        tomato.click()
        assert "Moving tomato: tap a square" in status.inner_text()
        assert page.locator(".block.moving").count() == 1
        stop()
        assert "stays where it was" in status.inner_text()
        assert page.locator(".moving, .offer").count() == 0 and page.evaluate(place) == ""

    # The broccoli is in the way, so it isn't offered and tapping it moves nothing
    tomato.click()
    assert page.locator(".block.offer").count() == 0
    page.locator(".block[data-plant=Broccoli]").click()
    assert "Moving broccoli" in status.inner_text() and page.evaluate(place) == ""
    page.keyboard.press("Escape")

    tomato.click()
    square(2, 5).click()
    page.wait_for_selector(".block.placed[data-plant=Tomato]")
    page.wait_for_function(f"({place}) === '2,5,2'")
    assert "Tomato moved to row 3 from the north, column 6" in status.inner_text()

    # By keyboard: one square west, and the focus stays on the block
    page.wait_for_function("document.activeElement.dataset.plant === 'Tomato'")
    page.keyboard.press("Enter")
    page.keyboard.press("ArrowLeft")
    assert page.locator(".ghost").count() == 1
    page.keyboard.press("Enter")
    page.wait_for_function(f"({place}) === '2,4,2'")
    page.wait_for_function("document.activeElement.dataset.col === '4'")

    page.reload()
    page.wait_for_selector(".block.placed[data-row='2'][data-col='4']")

    # A second tab picks the move up, and a move there comes back here
    other = context.new_page()
    other.goto(f"{address}/planner")
    other.wait_for_selector(".block.placed[data-col='4']")
    other.locator(".block[data-plant=Tomato]").click()
    other.locator(".square[data-row='0'][data-col='6']").click()
    page.wait_for_selector(".block.placed[data-row='0'][data-col='6']", timeout=20000)
    assert page.evaluate(place) == "0,6,2"
    other.close()

    # The link carries it to someone with nothing saved
    link = page.evaluate("new URLSearchParams({v: 4, city: 'portland', plants: '" + ",".join(
        str(i) for i in plant_ids("Broccoli", "Tomato")) + f"', bed: '4x8', at: '{plant_ids('Tomato')[0]}:2.3.2'}}).toString()")
    fresh = browser.new_context(viewport={"width": 375, "height": 812})
    phone = fresh.new_page()
    phone.goto(f"{address}/planner?{link}")
    phone.wait_for_selector(".block.placed[data-row='2'][data-col='3']")
    assert phone.evaluate("document.documentElement.scrollWidth") <= 375
    fresh.close()

    page.get_by_role("button", name="Auto arrange").click()
    page.wait_for_function(f"({place}) === ''")
    page.wait_for_function("!document.querySelector('.block.placed')")
    assert "back where the planner puts it" in status.inner_text()
    assert page.evaluate("document.activeElement.closest('.arrange-by') !== null"), "the focus went with the button"

    # Two moves of one plant, the second before the first is drawn: neither is lost
    page.locator(".bed-rows li", has_text="Tomato").locator("input").fill("2")
    page.wait_for_function("document.querySelectorAll('.block[data-plant=Tomato]').length === 2")
    held = []
    page.route("**/_dash-update-component*", lambda route: held.append(route))
    tomato.first.click()
    square(2, 6).click()
    page.wait_for_function(f"({place}) === '2,6,2'")
    tomato.last.click()
    assert page.locator(".moving").count() == 0, "a plant was picked up before the last move was drawn"
    for route in held:
        route.continue_()
    page.unroute("**/_dash-update-component*")
    page.wait_for_selector(".block.placed[data-col='6']")
    page.locator(".block[data-plant=Tomato]:not(.placed)").click()
    page.locator(".offer").last.click()
    page.wait_for_function("document.querySelectorAll('.block.placed').length === 2")

    # Changing the bed ends a move, and a full bed says why nothing can move
    tomato.first.click()
    page.locator(".bed-length input, input.bed-length").fill("7")
    page.wait_for_function("document.querySelector('.bed-status').innerText.includes('The bed changed')")
    page.locator(".bed-width input, input.bed-width").fill("1")
    page.locator(".bed-length input, input.bed-length").fill("1")
    page.wait_for_selector(".bed-grid[data-rows='1'][data-cols='1'] .block")
    page.locator(".block").first.click()
    assert "The bed is full" in status.inner_text()
    context.close()
    assert errors == []


def choose_plant(page, name):
    page.locator("#add-plant").click()
    # The search box opens a moment after the click, and letters typed before it are lost
    page.locator(".dash-dropdown-search").fill(name)
    page.locator(".dash-dropdown-option").get_by_text(name, exact=True).click()
    # With more than one bed, it asks which
    page.locator("#add-ask button").first.wait_for()


def test_several_beds(address, browser):
    """Add and remove a bed, mark squares by tap and key, arrange by water, reload, and a second tab."""
    context = browser.new_context(viewport={"width": 1280, "height": 900})
    context.add_init_script("""if (!localStorage.getItem("garden-plan")) localStorage.setItem("garden-plan", JSON.stringify({version: 4,
        city: "Portland", plants: ["Bush Bean", "Lettuce"], bed: {width: 3, length: 4, mode: "out", counts: {"Bush Bean": 18}}}))""")
    page, errors = context.new_page(), []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.on("console", lambda message: errors.append(message.text) if "Dash callback" in message.text else None)
    beds = page.locator(".one-bed")

    def saved(test):
        page.wait_for_function(f"(beds => beds && {test})(JSON.parse(localStorage.getItem('garden-plan')).beds)")

    def says(text):
        page.wait_for_function("text => document.querySelector('#plan-summary')?.innerText === text", arg=text)

    page.goto(f"{address}/planner")
    says("1 bed, 12 squares, 9 free.")
    assert not beds.get_by_role("button", name="Remove").is_visible(), "the only bed can't be removed"
    page.wait_for_function("document.querySelector('.total').innerText === '2'")  # the squares each plant takes show without a change

    page.get_by_role("button", name="Add a bed").click()
    says("2 beds, 44 squares, 41 free.")
    choose_plant(page, "Dahlia")
    asked = page.locator("#add-ask")
    asked.get_by_role("button", name="Bed 2").click()
    says("2 beds, 44 squares, 40 free.")
    asked.get_by_text("Dahlia is in Bed 2").wait_for()
    assert beds.nth(0).locator(".bed-rows li").count() == 2 and beds.nth(1).locator(".bed-rows li").count() == 1
    # A plant already in the first bed can go in the second too, and stays in both
    choose_plant(page, "Lettuce")
    assert asked.get_by_role("button").all_inner_texts() == ["Bed 2"]
    asked.get_by_role("button", name="Bed 2").click()
    says("2 beds, 44 squares, 39 free.")
    second = beds.nth(1)
    second.locator(".bed-name input, input.bed-name").first.fill("Flowers")
    second.locator(".bed-length input, input.bed-length").first.fill("6")
    second.get_by_text("Grow up: free-standing").click()
    says("2 beds, 36 squares, 31 free.")
    saved("beds[1].name === 'Flowers' && beds[1].mode === 'free' && beds[0].mode === 'out' && beds[0].length === 4")

    # Mark a square by tap, then the one beside it from the keyboard
    second.locator(".square[data-row='3'][data-col='3']").click()
    second.locator(".square.path[data-col='3']").wait_for()
    page.wait_for_function("document.activeElement.dataset.row === '3' && document.activeElement.dataset.col === '3'")
    page.keyboard.press("ArrowRight")
    second.get_by_text("kept empty", exact=True).click()
    second.locator(".square[data-row='3'][data-col='4']").focus()
    page.keyboard.press("Enter")
    second.locator(".square.keep[data-col='4']").wait_for()
    says("2 beds, 36 squares, 29 free, 1 path square, 1 square kept empty.")
    assert "will be kept empty" in second.locator(".bed-status").inner_text()
    # A marked square isn't offered to a plant, and tapping it while moving one does nothing
    second.locator(".block[data-plant=Dahlia]").click()
    assert second.locator(".square.path.offer, .square.keep.offer").count() == 0 and second.locator(".offer").count() > 5
    second.locator(".square.path").click()
    assert second.locator(".square.path").count() == 1 and second.locator(".moving").count() == 1
    page.keyboard.press("Escape")
    # Tapping it again clears it
    second.locator(".square.keep").click()
    says("2 beds, 36 squares, 30 free, 1 path square.")

    # By water: lettuce needs the most, and starts by the water in the south
    first = beds.nth(0)
    first.locator(".bed-mixed").get_by_text("mixes plants").wait_for()
    assert not first.locator(".water-edge").is_visible()
    first.get_by_text("Water need").click()
    first.locator(".block[data-plant=Lettuce][data-row='2']").wait_for()
    first.locator(".water-edge").get_by_text("North").click()
    first.locator(".block[data-plant=Lettuce][data-row='0']").wait_for()
    saved("beds[0].arrange === 'water' && beds[0].water === 'north' && beds[1].path.length === 1")

    # Remove it, put it back as it was, and reload
    second.get_by_role("button", name="Remove").click()
    says("1 bed, 12 squares, 9 free.")
    page.locator("#beds-said").get_by_text("lists it with a count of 0").wait_for()
    assert first.locator(".bed-rows li").count() == 3
    page.get_by_role("button", name="Undo").click()
    says("2 beds, 36 squares, 30 free, 1 path square.")
    assert first.locator(".bed-rows li").count() == 2 and not page.get_by_role("button", name="Undo").is_visible()
    saved("beds.length === 2 && beds[1].path.length === 1")
    page.reload()
    says("2 beds, 36 squares, 30 free, 1 path square.")
    assert second.locator(".bed-name input, input.bed-name").first.input_value() == "Flowers"
    assert page.evaluate("document.documentElement.scrollWidth") <= 1280

    # A second tab has the same beds, and a mark made there comes back here
    other = context.new_page()
    other.goto(f"{address}/planner")
    other.locator(".one-bed").nth(1).locator(".square[data-row='3'][data-col='0']").click()
    page.wait_for_function("document.querySelector('#plan-summary')?.innerText.includes('2 path squares')", timeout=20000)
    other.close()

    # The link carries it all to a phone
    plan = page.evaluate("JSON.parse(localStorage.getItem('garden-plan'))")
    with open(ROOT / "data" / "plants.csv", encoding="utf-8", newline="") as file:
        ids = {row["common_name"]: int(row["plant_id"]) for row in csv.DictReader(file)}
    fresh = browser.new_context(viewport={"width": 375, "height": 812})
    phone = fresh.new_page()
    phone.goto(f"{address}/planner{to_link({'unit': 'F', **plan}, ids)}")
    phone.wait_for_function("document.querySelector('#plan-summary')?.innerText === '2 beds, 36 squares, 29 free, 2 path squares.'")
    assert phone.evaluate("document.documentElement.scrollWidth") <= 375
    fresh.close()
    context.close()
    assert errors == []


def test_undoing_a_removed_bed(address, browser):
    """Nothing planted since then is lost, and a bed's name can hold anything."""
    context = browser.new_context(viewport={"width": 1280, "height": 900})
    page, errors = context.new_page(), []
    page.on("pageerror", lambda error: errors.append(str(error)))
    beds = page.locator(".one-bed")

    def opened(plan):
        page.goto(f"{address}/about")
        page.evaluate("plan => localStorage.setItem('garden-plan', JSON.stringify(plan))", plan)
        page.goto(f"{address}/planner")
        page.wait_for_selector(".one-bed .bed-grid")

    def rows(number):
        return {row.locator(".bed-plant").inner_text(): row.locator("input").input_value() for row in beds.nth(number).locator(".bed-rows li").all()}

    def has(count):
        page.wait_for_function("n => document.querySelectorAll('.one-bed .bed-grid').length === n", arg=count)

    two = {"version": 5, "city": "Portland", "plants": ["Basil", "Tomato"], "beds": [{"name": "Dan$'s %PLANT%"}, {"name": "$$ bed", "plants": ["Basil"]}]}
    for number, plant in [(0, "Tomato"), (1, "Basil")]:
        opened(two)
        has(2)
        before = [rows(0), rows(1)]
        assert beds.nth(number).get_by_role("button", name="Remove").get_attribute("aria-label") == "Remove " + two["beds"][number]["name"]
        beds.nth(number).get_by_role("button", name="Remove").click()
        has(1)
        assert rows(0)[plant] == "0"
        beds.nth(0).locator(".bed-rows li", has_text=plant).locator("input").fill("2")
        page.wait_for_function("plant => JSON.parse(localStorage.getItem('garden-plan')).beds[0].counts[plant] === 2", arg=plant)
        page.locator("#undo-remove").click()
        has(2)
        assert rows(number) == before[number] and rows(1 - number) == {**before[1 - number], plant: "2"}

    # The name is shown as it is when a plant asks which bed
    choose_plant(page, "Dahlia")
    assert page.locator("#add-ask button").all_inner_texts() == ["Dan$'s %PLANT%", "$$ bed"]

    # The starter plants move to the next bed as they were
    page.goto(f"{address}/about")
    page.evaluate("localStorage.removeItem('garden-plan')")
    page.goto(f"{address}/planner")
    has(1)
    starters = rows(0)
    page.locator("#add-bed").click()
    has(2)
    beds.nth(0).get_by_role("button", name="Remove").click()
    has(1)
    page.wait_for_function("document.querySelector('#plan-summary').innerText === '1 bed, 32 squares, none free.'")
    assert rows(0) == starters and "still picked" not in page.locator("#beds-said").inner_text()
    assert page.locator("#undo-remove").inner_text() == "Undo removing Bed 1"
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
    page.locator(".bed-width input, input.bed-width").fill("5")
    page.wait_for_function("JSON.parse(localStorage.getItem('garden-plan')).beds?.[0].width === 5")
    assert page.evaluate("[JSON.parse(localStorage.getItem('garden-plan')).unit, document.documentElement.dataset.unit]") == ["C", "C"]
    context.close()
