"""Opens each tab 375px wide in a real browser: nothing may scroll sideways, and no
text may be smaller than 12px. Also checks that a saved plan comes back, that a
change is saved, and that a second open tab picks it up.

Uses the Edge or Chrome already on the computer, so it needs no extra package.
The page loads in a 375px frame, because browsers won't make a window that
narrow. The frame measures the page and reports back to the test server.
Run `python scripts/model.py` first.
"""

import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from dashboard.theme import DARK, LIGHT  # noqa: E402
BROWSERS = [
    "google-chrome", "chromium", "chrome", "msedge",
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
]

SERVER = r'''
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from flask import request
from dashboard.app import app

@app.server.route("/phone-frame")
def frame():
    return """<script>
    localStorage.setItem("garden-plan", JSON.stringify({version: 2, city: "Bend", plants: ["Brussels Sprouts", "Tomato"],
        bed: {width: 4, length: 8, mode: "out", counts: {Tomato: 2}}}));
    const saved = () => JSON.parse(localStorage.getItem("garden-plan"));
    </script>
    <iframe id=f src="/" style="width:375px;height:812px;border:0"></iframe>
    <iframe id=planner src="/planner" style="width:375px;height:812px;border:0"></iframe>
    <iframe id=about src="/about" style="width:375px;height:812px;border:0"></iframe><script>
    const inside = id => document.getElementById(id).contentDocument;
    const started = Date.now();
    const timer = setInterval(() => {
        const doc = document.getElementById("f").contentDocument;
        const charts = [...doc.querySelectorAll(".js-plotly-plot")]
            .filter(c => c.data && c.data.length && c.querySelector(".main-svg")).length;
        const rows = doc.querySelectorAll("#plant-grid .ag-row").length;
        const ready = charts === 2 && rows > 0 && doc.querySelector("#briefing p")
            && inside("planner").querySelector(".block");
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
            for (const id of ["f", "planner", "about"]) {
                const page = inside(id), all = [...page.querySelectorAll("body *")];
                measured[id] = {
                    width: page.documentElement.scrollWidth,
                    oneLine: Math.abs(page.querySelector(".theme-control").getBoundingClientRect().bottom
                        - page.querySelector(".masthead nav").getBoundingClientRect().bottom) < 6,
                    wide: all.filter(e => e.getBoundingClientRect().right > 376 && !e.closest("#plant-grid, svg"))
                        .map(e => e.id || e.className).slice(0, 5),
                    small: all.filter(e => [...e.childNodes].some(n => n.nodeType === 3 && n.textContent.trim())
                            && e.getClientRects().length && parseFloat(page.defaultView.getComputedStyle(e).fontSize) < 12)
                        .map(e => e.textContent.slice(0, 30)).slice(0, 5),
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
                if (!(reloaded && saved().plants.length === 0) && Date.now() - changed < 10000) return;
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
                const send = (dark, about, themes) => fetch("/phone-result", {method: "POST", body: JSON.stringify({
                    ready: Boolean(ready), pages: measured, gridHidden: gridHidden, back: back, after: after,
                    reloaded: reloaded, drawn: dark, about: about, switched: drawn(), theme: themes, bed: saved().bed, added: saved().plants, help: inside("planner").getElementById("count-help").textContent, squares: inside("planner").getElementById("bed-squares").textContent})});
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

@app.server.route("/phone-result", methods=["POST"])
def result():
    Path(sys.argv[3]).write_bytes(request.get_data())
    return "ok"

app.run(port=int(sys.argv[2]))
'''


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


def test_page_fits_and_reads_on_a_phone(tmp_path, app_folder):
    browser = next((path for name in BROWSERS if (path := shutil.which(name))), None)
    if not browser:
        # GitHub's machines have Chrome, so a skip there would hide a lost check
        assert not os.environ.get("CI"), "no browser found"
        pytest.skip("needs Edge or Chrome")

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    result = tmp_path / "result.json"
    # WEB_CONCURRENCY=2 skips the startup rebuild, forecast refresh and scheduler
    server = subprocess.Popen(
        [sys.executable, "-c", SERVER, str(ROOT), str(port), str(result)],
        cwd=app_folder, env={**os.environ, "WEB_CONCURRENCY": "2"},
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    window = None
    try:
        assert wait_for(lambda: answers(port), 30), "the app didn't start"
        window = subprocess.Popen(
            [browser, "--headless=new", "--disable-gpu", "--no-sandbox", "--no-first-run",
             "--hide-scrollbars",  # phones draw them over the page; desktops take 15px
             f"--user-data-dir={tmp_path / 'profile'}", f"http://127.0.0.1:{port}/phone-frame"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        assert wait_for(lambda: result.exists() and result.stat().st_size, 60), "the browser never reported"
        time.sleep(0.2)
        page = json.loads(result.read_text())
        assert page["ready"], "the page didn't finish loading"
        assert len(page["pages"]) == 3
        for name, found in page["pages"].items():
            assert found["width"] <= 375, f"{name} is too wide: {found}"
            assert found["wide"] == [], f"{name} is cut off on the right: {found['wide']}"
            assert found["oneLine"], f"{name}: the theme isn't on the same line as the tabs"
            assert found["small"] == [], f"{name} has text smaller than 12px: {found['small']}"
        # Chrome on Linux rounds the column widths up by 1px
        assert 0 <= page["gridHidden"] <= 1, f"{page['gridHidden']}px of the plant picker is cut off"

        plan = {"version": 2, "city": "Bend", "plants": ["Brussels Sprouts", "Tomato"], "bed": {"width": 4, "length": 8, "mode": "out", "counts": {"Tomato": 2}}}
        assert page["back"]["plan"] == plan, "opening the page changed the saved plan"
        assert page["back"]["city"].strip() == "Bend" and page["back"]["picked"] == "Picked: Brussels sprouts and tomato."
        assert page["after"] == {**plan, "plants": []}, "clearing the plants wasn't saved"
        assert page["reloaded"], "the second tab kept its old plan"
        assert page["bed"] == {"width": 6, "length": 8, "mode": "up", "counts": {"Tomato": 2, "Basil": 9}}, "a change to the bed was lost"
        assert len(page["added"]) == 19 and page["added"][-1] == "Dahlia"
        assert page["help"].endswith("Onion is still 9.")
        assert page["squares"] == "48 squares"
        assert page["theme"] == ["dark"] * 5, "the theme wasn't saved, shown, passed on to another open tab, or kept after a reload"

        def rgb(color):
            return f"rgb({', '.join(str(int(color[i:i + 2], 16)) for i in (1, 3, 5))})"

        high = "ink"  # the temperature chart's first line
        assert page["about"] == rgb(DARK["ground"]), "another open tab isn't drawn in the dark colors"
        assert page["drawn"] == [rgb(DARK["ground"]), rgb(DARK[high])], "a reload lost the dark colors"
        assert page["switched"] == [rgb(LIGHT["ground"]), rgb(LIGHT[high])], "the page or its charts didn't switch back"
    finally:
        for process in (window, server):
            if process:
                process.terminate()
                process.wait(10)
