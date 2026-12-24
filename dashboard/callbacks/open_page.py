# open_page.py
# Builds the tab for the address that was opened, with the saved plan filled in,
# and saves the plan again whenever it changes

from dash import callback, clientside_callback, Input, no_update, Output, State

from dashboard import helpers
from dashboard.guides import guides
from dashboard.layout import guide_page, guides_page, notices, planner_page, week_page
from dashboard.saved_plan import MAX_LINK, VERSION, clean, counts_are_squares, from_link, to_link
from dashboard.units import fill

# The server can't see the address, the screen or what's saved, so the browser reports
# them once, when the page opens. The saved plan is read here, before any default is
# on the page, so a default can never be saved over it. 768 matches assets/almanac.css.
# A shared link's query comes off the address once it's read. Left there, a reload or
# a bookmark would put the old plan back over later changes.
# A page brought back by the Back button is stale, so it reloads. So does one in a
# second tab when the plan changes elsewhere: it would save its old copy over the new.
clientside_callback(
    """function(_) {
        let saved = null, canSave = false;
        try {
            localStorage.setItem("garden-test", "1");
            localStorage.removeItem("garden-test");
            canSave = true;
            saved = JSON.parse(localStorage.getItem("garden-plan"));
        } catch (e) {}
        // A guide doesn't show the plan, and a reload would lose the reader's place
        const guide = /^\\/guides(\\/|$)/.test(location.pathname);
        window.addEventListener("pageshow", e => { if (e.persisted && !guide) location.reload(); });
        // Not when only the theme or the unit changed: page.py shows those without a reload
        const plan = text => { const {city, plants, beds, bed} = window.gardenTheme.read(text); return JSON.stringify([city, plants, beds, bed]); };
        if (!guide) window.addEventListener("storage", e => {
            if (e.key === "garden-plan" && plan(e.oldValue) !== plan(e.newValue)) location.reload();
        });
        // A guide links to /#rain. The page fills in after the browser has looked for that spot,
        // so stay on it while the page grows, until the reader does something.
        if (location.hash === "#rain") {
            const follow = new ResizeObserver(() => document.getElementById("rain")?.scrollIntoView());
            follow.observe(document.body);
            const stop = () => follow.disconnect();
            for (const act of ["wheel", "touchstart", "pointerdown", "keydown"]) addEventListener(act, stop, {once: true, passive: true});
            setTimeout(stop, 15000);
        }
        // Dash's copy control is a plain div, so give it a button's keys
        document.addEventListener("keydown", e => {
            if (e.target.id === "copy-link" && (e.key === "Enter" || e.key === " ")) { e.preventDefault(); e.target.click(); }
        });
        if (location.pathname.startsWith("/planner")) document.title = "Planner: The Garden Almanac";
        if (guide) document.title = "Guides: The Garden Almanac";
        const opened = {path: location.pathname, address: location.origin + location.pathname,
                        query: location.search, saved: saved, canSave: canSave};
        if (location.search) history.replaceState(null, "", location.pathname);
        return [opened, window.innerWidth < 768];
    }""",
    Output("opened", "data"),
    Output("is-phone", "data"),
    Input("page", "id"),
)


@callback(
    Output("page", "children"),
    Output("city-store", "data"),
    Output("selected-plants-store", "data"),
    Output("bed-store", "data"),
    Output("counts-reset", "data"),
    Output("unit-store", "data"),
    Input("opened", "data"),
    State("is-phone", "data"),
    prevent_initial_call=True,
)
def open_page(opened, is_phone):
    path = opened["path"].rstrip("/")
    unit = clean(opened.get("saved"), [], {})["unit"]
    if path == "/guides" or path.startswith("/guides/"):
        guide = next((g for g in guides() if path == f"/guides/{g['slug']}"), None)
        # The plan's stores stay empty, so reading a guide can't change what's saved
        return guide_page(guide, unit) if guide else guides_page(missing=path != "/guides"), *[no_update] * 4, unit
    con = helpers.get_con()
    states = dict(con.execute("SELECT city, state FROM cities ORDER BY city").fetchall())
    cities = list(states)
    plants = con.execute("""
        SELECT
            common_name AS "Plant",
            REPLACE(growing_season, ' Season', '') AS "Season",
            REPLACE(harvest_type, 'Vegetable', 'Veg') AS "Type",
            CASE WHEN direct_sow THEN 'Direct'
                 ELSE CAST(CAST(weeks_indoor_before_transplant AS INTEGER) AS VARCHAR) || ' wk indoors'
            END AS "Sow",
            CONCAT_WS(', ',
                CASE WHEN attracts_bees THEN 'bees' END,
                CASE WHEN attracts_butterflies THEN 'butterflies' END,
                CASE WHEN attracts_hummingbirds THEN 'hummingbirds' END) AS "Pollinators",
            is_vegetable AS "Vegetable"
        FROM plants
        ORDER BY common_name
    """).df().to_dict("records")
    plant_ids = dict(con.execute("SELECT common_name, plant_id FROM plants").fetchall())
    spaces = helpers.plant_spaces(con)
    con.close()

    def without_starting_counts(plan):
        # The page leaves these out too. If they came in, opening it would look like a change.
        for bed in plan["beds"]:
            bed["counts"] = {name: n for name, n in bed["counts"].items() if n != spaces[name]["start"]}
        return plan

    # A link wins over what's saved
    saved = without_starting_counts(clean(opened.get("saved"), cities, plant_ids))
    linked = from_link(opened.get("query"), cities, plant_ids)
    plan = without_starting_counts(clean(linked, cities, plant_ids)) if linked else saved
    # Only a plan is worth a note: °F or °C is one click to put back
    replaced = {**plan, "unit": saved["unit"]} != saved and {**saved, "unit": "F"} != clean(None, cities, plant_ids)
    reset = counts_are_squares(linked or opened.get("saved"), plant_ids)
    can_save = opened.get("canSave", True)
    # Each bed's id only lasts while the page is open: its place can change, and this can't
    plan["beds"] = [{"id": str(number), **bed} for number, bed in enumerate(plan["beds"], 1)]
    if path == "/planner":
        page = planner_page(plan, spaces, notices(replaced, reset), can_save)
    else:
        page = week_page(states, plants, plan, is_phone, notices(replaced, reset), can_save)
    return page, plan["city"], plan["plants"], plan["beds"], reset, plan["unit"]


# ── Save ──────────────────────────────────────────────────────────────────────
# In the browser, so a change is saved at once. The stores are empty until the page
# is built, and an empty plan is never saved.
# Opening a page isn't a change, so it saves nothing unless a link brought the plan, or
# its counts were just reset: saving those means the note about it is shown once.
# Otherwise a tab that was still opening could save the copy it had read over a newer one.
# This writes storage itself because Dash's local Store did exactly that: it keeps its own
# copy, and puts it back when the page redraws.
clientside_callback(
    """function(city, plants, stored, opened, reset, unit) {
        if (!(city && plants && stored)) return;
        const beds = stored.map(({id, ...bed}) => bed);
        unit = window.gardenUnit.picked || unit;
        window.gardenUnit.show(unit);  // a link can bring its own
        const plan = {version: %d, city: city, plants: plants, beds: beds}, text = JSON.stringify(plan);
        if (window.gardenPlan === undefined && !opened.query && !reset) window.gardenPlan = text;
        if (window.gardenPlan === text) return;
        window.gardenPlan = text;
        const theme = window.gardenTheme.choice;
        const kept = JSON.stringify({...plan, ...(theme !== "auto" && {theme: theme}), ...(unit === "C" && {unit: unit})});
        try { localStorage.setItem("garden-plan", kept); } catch (e) {}  // blocked: the page says so
    }""" % VERSION,
    Input("city-store", "data"),
    Input("selected-plants-store", "data"),
    Input("bed-store", "data"),
    State("opened", "data"),
    State("counts-reset", "data"),
    State("unit-store", "data"),
)

clientside_callback(
    "function(city, old) { return city && city !== old ? city : window.dash_clientside.no_update; }",
    Output("city-store", "data", allow_duplicate=True),
    Input("city-dropdown", "value"),
    State("city-store", "data"),
    prevent_initial_call=True,
)

@callback(
    Output("copy-link", "content"),
    Output("link-note", "children"),
    Output("copy-link", "style"),
    Input("city-store", "data"),
    Input("selected-plants-store", "data"),
    Input("bed-store", "data"),
    Input("unit-store", "data"),
    State("opened", "data"),
)
def link_to_plan(city, plants, beds, unit, opened):
    con = helpers.get_con()
    plant_ids = dict(con.execute("SELECT common_name, plant_id FROM plants").fetchall())
    con.close()
    link = opened["address"] + to_link({"city": city, "plants": plants, "beds": beds, "unit": unit}, plant_ids)
    if len(link) > MAX_LINK:
        return "", (f"This plan is too long for a link: {len(link):,} characters, and the most that opens reliably is {MAX_LINK:,}. "
                    "It's still saved in this browser. Fewer marked squares or moved plants would shorten it."), {"display": "none"}
    return link, "", {}


# Tells the keyboard and screen readers that the copy control is a button
clientside_callback(
    """function(id) {
        const copy = document.getElementById(id);
        copy.tabIndex = 0;
        copy.setAttribute("role", "button");
        copy.setAttribute("aria-live", "polite");
        return window.dash_clientside.no_update;
    }""",
    Output("copy-link", "title"),
    Input("copy-link", "id"),
)


# Reloading with nothing saved is the surest way back to a fresh page
clientside_callback(
    """function(clicks) {
        if (clicks && confirm("Clear your city, plants, beds, colors and temperature unit from this browser?")) {
            try { localStorage.removeItem("garden-plan"); } catch (e) {}
            location.reload();
        }
        return window.dash_clientside.no_update;
    }""",
    Output("start-over", "title"),
    Input("start-over", "n_clicks"),
    prevent_initial_call=True,
)


clientside_callback(
    """function(title) {
        document.title = title + ": The Garden Almanac";
        return window.dash_clientside.no_update;
    }""",
    Output("guide-title", "data"),
    Input("guide-title", "data"),
)


@callback(
    Output("guide-text", "children"),
    Input("unit-store", "data"),
    State("opened", "data"),
    prevent_initial_call=True,
)
def guide_in_unit(unit, opened):
    return next(fill(g["text"], unit) for g in guides() if opened["path"].rstrip("/") == f"/guides/{g['slug']}")
