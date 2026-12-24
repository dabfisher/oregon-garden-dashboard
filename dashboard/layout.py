# layout.py
# What is on each tab and where. callbacks/open_page.py builds the tab that was
# opened, and the other callbacks fill it in.

import json

import dash_ag_grid as dag
from dash import dcc, html
from plotly.io.json import to_json_plotly

from dashboard import helpers
from dashboard.almanac import bed_plants, in_beds, long_day
from dashboard.guides import GROUPS, guides, planned
from dashboard.planner import EDGES
from dashboard.saved_plan import MAX_COUNT, MAX_LENGTH, MAX_NAME, MAX_WIDTH
from dashboard.theme import COLORS
from dashboard.units import fill

STATES = {"OR": "Oregon", "ID": "Idaho"}  # in menu order
GITHUB = "https://github.com/dabfisher/oregon-garden-dashboard"
TABS = [("This week", "/"), ("Planner", "/planner"), ("Guides", "/guides"), ("How this works", "/about")]  # about.py uses these too
THEMES = ["Auto", "Light", "Dark"]
ARRANGE_BY = {"height": "Height: tall to the north", "size": "Size: biggest first", "time": "Planting time: together", "water": "Water need: wettest by the water"}
UNIT_NAMES = {"F": "Fahrenheit", "C": "Celsius"}

GRID_THEME = f"""themeQuartz.withParams({{
    fontFamily: "'Instrument Sans', Arial, sans-serif", fontSize: 13, headerFontSize: 12, spacing: 5, cellHorizontalPadding: 5,
    backgroundColor: '{COLORS["ground"]}', foregroundColor: '{COLORS["ink"]}', accentColor: '{COLORS["ink"]}',
    headerBackgroundColor: '{COLORS["ground"]}', headerTextColor: '{COLORS["muted"]}', headerColumnResizeHandleDisplay: 'none',
    borderColor: '{COLORS["rule-light"]}', wrapperBorder: false, wrapperBorderRadius: 0, borderRadius: 0,
    rowHoverColor: '{COLORS["rule-light"]}', selectedRowBackgroundColor: '{COLORS["rule-light"]}', browserColorScheme: 'inherit'
}})"""


def grid_columns(is_phone):
    """The picker's columns. A phone has room for three; the filters cover season there."""
    wrap = {"wrapText": True, "autoHeight": True}
    return [
        # flex fills the space left over. On a slow load the grid can skip that
        # step, so width is a fallback that still fits a phone (default: 200px).
        {"field": "Plant", "flex": 1, "width": 120, "minWidth": 110, "cellClass": "grid-plant", **wrap},
        {"field": "Season", "width": 90, "hide": bool(is_phone)},
        {"field": "Type", "width": 84 if is_phone else 120},
        {"field": "Sow", "width": 110, "hide": bool(is_phone), "headerTooltip": "Sow direct, or weeks to start indoors"},
        {"field": "Pollinators", "width": 98 if is_phone else 200, "cellClass": "grid-words", **wrap},
    ]


def grid_filter(id, label, options=None):
    return dcc.Dropdown(id=id, placeholder=label, options=options or [], clearable=True, searchable=False)


def long_date():
    today = helpers.today()
    return f"{today:%A, %B} {today.day}, {today.year}"


def theme_buttons():
    """Auto · Light · Dark. The script in page.py handles the clicks."""
    buttons = [html.Button(name, type="button", **{"data-pick-theme": name.lower()}) for name in THEMES]
    return [buttons[0], " · ", buttons[1], " · ", buttons[2]]


def unit_buttons():
    """°F · °C, handled there too."""
    fahrenheit, celsius = [html.Button(f"°{unit}", type="button", **{"data-pick-unit": unit, "aria-label": name})
                           for unit, name in UNIT_NAMES.items()]
    return [fahrenheit, " · ", celsius]


def masthead(current):
    return html.Header([
        html.Div("The Garden Almanac · Oregon", className="masthead-name"),
        html.Div(long_date(), className="masthead-date"),
        html.Nav([
            html.A(name, href=href, **({"aria-current": "page"} if name == current else {})) for name, href in TABS
        ], **{"aria-label": "Sections"}),
        html.Div(unit_buttons(), className="unit-control", role="group", **{"aria-label": "Temperature"}),
        html.Div(theme_buttons(), id="theme-control", className="theme-control", role="group", **{"aria-label": "Colors"}),
    ], className="masthead")


def city_options(states):
    """The city menu, grouped by state. states is {city: "OR"}. A heading is an option
    nobody can pick, because Dash's dropdown has no groups of its own."""
    options = []
    for code, name in STATES.items():
        options.append({"label": html.Span(name, className="menu-heading"), "value": f"heading-{code}", "disabled": True})
        options += [{"label": city, "value": city} for city, state in states.items() if state == code]
    return options


def lead(states, city):
    return html.Section([
        html.Div([
            html.H1([
                "Gardening in ",
                html.Span([
                    dcc.Dropdown(
                        id="city-dropdown",
                        options=city_options(states), value=city, clearable=False, searchable=False,
                        maxHeight=420,  # every city in view, so Idaho isn't hidden below a scroll
                    ), ",",
                ], className="city"),
                " ", html.Span("this week", className="this-week"),
            ]),
            html.Div(id="briefing", className="briefing"),
        ]),
        html.Aside(id="frost-note", className="note"),
    ], className="lead with-note")


def picker(plants, picked, is_phone):
    return html.Section([
        html.Div([
            html.H2("Your plants"),
            dcc.Input(id="plant-search", type="search", placeholder="Search plants by name", debounce=False, className="plant-search"),
            html.Div([
                grid_filter("growing-season-filter", "Any season", sorted({p["Season"] for p in plants})),
                grid_filter("harvest-type-filter", "Any type", sorted({p["Type"] for p in plants})),
                grid_filter("pollinator-filter", "Any pollinator", [
                    {"label": "Attracts bees", "value": "bees"},
                    {"label": "Attracts butterflies", "value": "butterflies"},
                    {"label": "Attracts hummingbirds", "value": "hummingbirds"},
                ]),
            ], className="filters"),
            dag.AgGrid(
                id="plant-grid",
                # Rows are tracked by name, so a selection survives sorting and filtering
                getRowId="params.data.Plant",
                rowData=plants,
                selectedRows=[p for p in plants if p["Plant"] in picked],
                columnDefs=grid_columns(is_phone),
                defaultColDef={
                    "filter": "agTextColumnFilter",
                    "suppressHeaderFilterButton": True,
                    "suppressHeaderMenuButton": True,
                    "resizable": False,
                    "suppressMovable": True,
                },
                dashGridOptions={
                    "rowSelection": {
                        "mode": "multiRow", "enableClickSelection": True,
                        "enableSelectionWithoutKeys": True, "headerCheckbox": False,
                    },
                    "selectionColumnDef": {"width": 30},
                    "theme": {"function": GRID_THEME},
                },
                style={"height": "380px"},
            ),
            html.Div([
                html.Span(id="picked-plants"), " ",
                html.Button("Select all vegetables", id="select-vegetables", className="text-link"), " · ",
                html.Button("Select all vegetables and fruit", id="select-edibles", className="text-link"), " · ",
                html.Button("Clear", id="clear-button", className="text-link"), " · ",
                html.Button("Export these dates (CSV)", id="export-button", className="text-link"),
                dcc.Download(id="export-download"),
            ], className="picked"),
        ]),
        html.Aside([
            html.Strong("What picking does"),
            html.P("The briefing, the six weeks and the year above follow the plants you pick here."),
            html.P("Your city and plants are saved further down, with a link to copy as a backup."),
        ], className="note"),
    ], className="section with-note")


weather = html.Section([html.Div(id="rain"), html.Div(id="ten-days")], className="section weather")

sun_and_soil = html.Section([
    html.H3("Sun and soil"),
    html.P(id="sun-today", className="caption"),
    html.Div([
        dcc.Graph(id="daylight-chart", config={"displayModeBar": False}),
        dcc.Graph(id="temperature-chart", config={"displayModeBar": False}),
        dcc.Store(id="daylight-figure"),
        dcc.Store(id="temperature-figure"),
    ], className="charts"),
    html.P("Daylight: the steps are the clock changes in March and November. Temperature: average highs and lows since 1940, "
           "and soil in the top 3 inches, smoothed over a week.",
           className="caption"),
], className="section")

# Credits are required by both data providers
footer = html.Footer([
    html.Div([
        "Weather data by ", html.A("Open-Meteo.com", href="https://open-meteo.com"),
        " (", html.A("CC BY 4.0", href="https://creativecommons.org/licenses/by/4.0/"), ") · Powered by ",
        html.A("SunriseSunset.io", href="https://sunrisesunset.io"),
        " · Planting rules from university Extension guides: ", html.A("OSU", href="https://extension.oregonstate.edu"),
        " and ", html.A("University of Idaho", href="https://www.uidaho.edu/extension"),
    ]),
    html.Div([html.A("How this works", href="/about"), " · ", html.A("Source on GitHub", href=GITHUB)]),
], className="footer")


def save_section(can_save):
    return html.Section([
        html.P(["Saved in this browser: your city, plants, beds and temperature unit. " if can_save else
                "This browser isn't letting the page save. ",
                html.Span("To keep them anywhere else, copy the link: it holds the whole plan." if can_save else
                          "To keep your plan, copy the link: it holds all of it.", className="quiet")]),
        html.P(id="link-note", className="caption over", role="status"),
        html.Div([
            # open_page.py makes this work from the keyboard
            dcc.Clipboard(id="copy-link", children="Copy link to this plan", copied_children="Link copied", className="text-link"),
            html.Button("Start over", id="start-over", className="text-link quiet"),
        ], className="save-links"),
    ], className="section save")


def notices(replaced, reset):
    """One line for each thing that happened to the plan as it opened."""
    said = []
    if replaced:
        said.append("This plan came from a link. It replaced the one saved in this browser.")
    if reset:
        said.append("Plant spacing has changed since this plan was saved, so each count was reset to fill its space once.")
    return html.Div([html.P(line, className="caption link-notice") for line in said], role="status") if said else None


def week_page(states, plants, plan, is_phone, notice, can_save):
    return [
        masthead("This week"),
        notice,
        html.Main([
            lead(states, plan["city"]),
            html.Section(id="six-weeks", className="section"),
            html.Section(id="year", className="section"),
            picker(plants, plan["plants"], is_phone),
            save_section(can_save),
            weather,
            sun_and_soil,
        ]),
        footer,
    ]


def feet_input(kind, uid, label, value, most):
    return html.Label([
        html.Span(label, className="hidden"),
        dcc.Input(id={"type": kind, "bed": uid}, type="number", value=value, min=1, max=most, step=1, className=f"feet {kind}"),
    ])


def bed_row(uid, name, count):
    return html.Li([
        html.Span(name, className="bed-plant"),
        html.Label([
            html.Span(f"How many {name}", className="hidden"),
            dcc.Input(id={"type": "count", "bed": uid, "plant": name}, type="number", value=count, min=0, max=MAX_COUNT, step=1, className="count"),
            html.Span(id={"type": "each", "bed": uid, "plant": name}),
        ]),
        html.Span(id={"type": "total", "bed": uid, "plant": name}, className="total"),
    ])


def bed_section(bed, names, spaces, alone):
    """One bed. bed["id"] is its number on this page, and isn't saved.
    callbacks/planner.py and assets/beds.js fill in the rest."""
    uid = bed["id"]

    def part(kind):
        return {"type": kind, "bed": uid}

    return html.Section([
        html.Div([
            html.H2(html.Label([html.Span("Name of this bed", className="hidden"),
                                dcc.Input(id=part("bed-name"), type="text", value=bed["name"], maxLength=MAX_NAME, placeholder="Name this bed", className="bed-name", autoComplete="off")])),
            html.Button("Remove", id=part("remove"), type="button", className="text-link quiet", title="Takes this bed out of the plan",
                        style={"display": "none"} if alone else {}, **{"data-do": "remove"}),
        ], className="bed-head"),
        html.P([
            feet_input("bed-width", uid, "Width in feet", bed["width"], MAX_WIDTH), " by ",
            feet_input("bed-length", uid, "Length in feet", bed["length"], MAX_LENGTH),
            " feet holds ", html.Span(id=part("bed-squares"), className="bed-squares"), ". ", html.Span(id=part("bed-fit"), role="status", className="bed-fit"),
        ], className="intro"),
        html.P(id=part("bed-help"), className="caption bed-help", role="alert"),
        dcc.RadioItems(
            id=part("spacing"), value=bed["mode"], className="spacing grow",
            options=[{"label": "Grow out: no supports", "value": "out"},
                     {"label": "Grow up: on a trellis", "value": "up"},
                     {"label": "Grow up: free-standing", "value": "free"}],
        ),
        html.Div([
            html.Span("Arrange by"),
            dcc.RadioItems(id=part("arrange"), value=bed.get("arrange", "height"), className="arrange-by", options=[
                {"label": label, "value": value} for value, label in ARRANGE_BY.items()]),
            html.Button("Auto arrange", id=part("auto-arrange"), type="button", className="text-link auto-arrange", title="Puts back every block you moved", **{"data-do": "auto"}),
        ], className="spacing arrange", role="group", **{"aria-label": "Arrange by"}),
        html.Div([
            html.Span("Water comes from the"),
            dcc.RadioItems(id=part("water"), value=bed.get("water", EDGES[0]), className="arrange-by water-edge",
                           options=[{"label": edge.capitalize(), "value": edge} for edge in EDGES]),
        ], id=part("water-edge"), className="spacing arrange", role="group", style={"display": "none"}, **{"aria-label": "The side the water comes from"}),
        html.Div([
            html.Div([
                html.P(id=part("bed-status"), className="bed-status", role="status"),
                html.Div(id=part("bed"), className="bed"),
                html.Div([
                    html.Span("Tap an empty square to make it"),
                    dcc.RadioItems(id=part("mark-as"), value="path", className="arrange-by mark-as",
                                   options=[{"label": "a path", "value": "path"}, {"label": "kept empty", "value": "keep"}]),
                ], className="spacing arrange", role="group", **{"aria-label": "What tapping an empty square does"}),
                html.P(id=part("bed-loose"), className="caption over bed-loose"),
                html.P(id=part("bed-left-out"), className="caption over bed-left-out"),
                html.P(id=part("bed-trellis"), className="caption bed-trellis"),
            ], id=part("bed-side"), className="bed-side"),
            html.Div([
                html.H3("In this bed"),
                html.Ol([bed_row(uid, name, bed["counts"].get(name, spaces[name]["start"])) for name in names], id=part("bed-rows"), className="bed-rows"),
                html.P(id=part("count-help"), className="caption over count-help", role="alert"),
                html.Div(["Free", html.Span(id=part("bed-free"), className="total")], className="bed-free"),
                html.Div(id=part("bed-groups"), className="bed-groups"),
                html.P(id=part("bed-mixed"), className="caption bed-mixed"),
                html.P(id=part("starter-note"), className="caption starter-note"),
            ]),
        ], className="bed-plan"),
    ], className="section one-bed", **{"data-bed": uid})


def planner_page(plan, spaces, notice, can_save):
    beds, names = plan["beds"], in_beds(plan["plants"], plan["beds"])
    # For adding a bed, a row or a choice in the browser. "%COUNT#" becomes a number.
    empty = {"id": "%BED%", "name": "%NAME%", "width": 4, "length": 8, "mode": "out", "counts": {}}
    templates = {
        "bed": bed_section(empty, [], spaces, False), "row": bed_row("%BED%", "%PLANT%", "%COUNT#"),
        "ask": html.Span("Add %PLANT% to:"),
        "choice": html.Button("%NAME%", type="button", className="text-link", **{"data-do": "add-to", "data-bed": "%BED%", "data-plant": "%PLANT%"}),
    }
    return [
        masthead("Planner"),
        notice,
        html.Main([
            html.Section([
                html.Div([
                    html.H1("Plan a bed"),
                    html.P(id="plan-summary", className="intro", role="status"),
                    html.Div([
                        dcc.Dropdown(id="add-plant", placeholder="Add a plant", options=[p for p in spaces if not all(p in inside for inside in names)],
                                     searchable=True, className="add-plant"),
                        html.Div(id="add-ask", className="add-ask", role="group", **{"aria-label": "Which bed?", "aria-live": "polite"}),
                    ], className="add-to-plan"),
                    html.P(["Plants come from your picks on ", html.A("This week", href="/"), " and start in the first bed. Change a count to see what fits, "
                            "or set it to 0 to leave a plant out. The last number is the squares it takes."], className="caption"),
                ]),
                html.Aside([
                    html.Strong("How the squares work"),
                    html.P("Each square is one foot. It holds one or more small plants, such as 16 carrots or 4 lettuces. A big plant takes several. "
                           "Tall plants shade the rest least along the north edge."),
                    html.P("Counts are plants, and part of a square takes a whole one. Each plant starts with enough to fill its space once. "
                           "Corn takes at least 4 squares in a block, so the wind can pollinate it."),
                    html.P("To move a plant, tap it, then tap an empty square. The rest fill in around it. Auto arrange undoes your moves. "
                           "Tap an empty square on its own to mark it, and again to clear it."),
                    html.P(["New to this? ", html.A("Raised beds or in the ground?", href="/guides/raised-beds-vs-in-ground"), " covers which to build, and how wide and deep."]),
                ], className="note"),
            ], className="lead with-note"),
            html.Div([bed_section(bed, inside, spaces, len(beds) == 1) for bed, inside in zip(beds, names)], id="beds"),
            html.Div([
                html.Button("Add a bed", type="button", id="add-bed", className="text-link", **{"data-do": "add-bed"}),
                html.Span([html.Span(id="beds-said", role="status", tabIndex=-1), " ",
                           html.Button("Undo", type="button", id="undo-remove", className="text-link", style={"display": "none"}, **{"data-do": "undo"})]),
            ], className="add-bed"),
            save_section(can_save),
        ]),
        footer,
        dcc.Store(id="plant-spaces", data=spaces),
        dcc.Store(id="starter-plants", data=bed_plants([])),
        dcc.Store(id="drawings"),  # what the server drew, by bed
        dcc.Store(id="bed-asked"),  # the last tap or key: see assets/move.js
        dcc.Store(id="bed-removed"),  # for Undo
        dcc.Store(id="templates", data=json.loads(to_json_plotly(templates))),
    ]


def guides_page(missing=False):
    """The index, built from the files in content/guides."""
    finished, later = guides(), planned()

    def group(name):
        found = [g for g in finished if g["group"] == name]
        return html.Section([
            html.H2(name),
            html.Ul([html.Li([html.A(g["title"], href=f"/guides/{g['slug']}"), html.P(g["summary"], className="caption")]) for g in found],
                    className="guide-list") if found else html.P("None finished yet.", className="caption"),
        ])

    return [
        masthead("Guides"),
        html.Main([
            html.H1("Guides"),
            html.P("There's no guide at that address. These are the ones there are.", className="intro", role="status") if missing else None,
            html.P("Plain answers to common garden questions, for Oregon.", className="intro"),
            *map(group, GROUPS),
            html.Section([
                html.H2("To be developed"),
                html.Dl([html.Div([html.Dt(name), html.Dd([html.Div(title) for g, title in later if g == name])])
                         for name in GROUPS if any(g == name for g, _ in later)]),
            ], className="planned") if later else None,
        ], className="guides"),
        footer,
    ]


def guide_page(guide, unit):
    checked = guide["checked"]
    return [
        masthead("Guides"),
        html.Main([
            html.P([html.A("Guides", href="/guides"), f" · {guide['group']}"], className="caption"),
            html.H1(guide["title"]),
            dcc.Markdown(fill(guide["text"], unit), id="guide-text", className="guide-text"),
            html.P(f"Last checked {long_day(checked)}, {checked.year}.", className="caption"),
        ], className="guide"),
        footer,
        dcc.Store(id="guide-title", data=guide["title"]),
    ]


# Shown until the server has built the tab. The line stays hidden for three seconds, so
# it's only seen if something is wrong.
def opening_page():
    return [masthead(None), html.P("Opening the almanac. If this stays, reload the page.", className="intro opening")]


# A function, so the date is today's and not the day the server started
def layout():
    return html.Div([
        dcc.Store(id="opened"),
        dcc.Store(id="is-phone"),
        dcc.Store(id="theme"),  # light or dark, set when it changes: see callbacks/theme.py
        # The open page's plan. open_page.py fills these, then saves every change in the browser, under garden-plan.
        dcc.Store(id="city-store"),
        dcc.Store(id="selected-plants-store"),
        dcc.Store(id="bed-store"),
        dcc.Store(id="counts-reset"),
        dcc.Store(id="unit-store"),  # F or C: page.py changes it when °F or °C is clicked
        html.Div(opening_page(), id="page", className="page"),
    ])
