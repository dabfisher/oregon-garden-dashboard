# layout.py
# What is on the page and where; the callbacks fill it in

import dash_ag_grid as dag
from dash import dcc, html

from dashboard.theme import COLORS

GITHUB = "https://github.com/dabfisher/oregon-garden-dashboard"

GRID_THEME = f"""themeQuartz.withParams({{
    fontFamily: "'Instrument Sans', Arial, sans-serif", fontSize: 13, headerFontSize: 12, spacing: 5, cellHorizontalPadding: 5,
    backgroundColor: '{COLORS["ground"]}', foregroundColor: '{COLORS["ink"]}', accentColor: '{COLORS["outside"]}',
    headerBackgroundColor: '{COLORS["ground"]}', headerTextColor: '{COLORS["muted"]}', headerColumnResizeHandleDisplay: 'none',
    borderColor: '{COLORS["rule-light"]}', wrapperBorder: false, wrapperBorderRadius: 0, borderRadius: 0,
    rowHoverColor: '{COLORS["rule-light"]}', selectedRowBackgroundColor: 'rgba(63,107,58,0.1)'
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


masthead = html.Header([
    html.Div("The Garden Almanac · Oregon", className="masthead-name"),
    html.Div([html.Span(id="header-date"), " · ", html.A("How this works", href="/about")]),
], className="masthead")

lead = html.Section([
    html.Div([
        html.H1([
            "Gardening in ",
            html.Span([
                dcc.Dropdown(
                    id="city-dropdown",
                    # Not empty: a value missing from the list sometimes left the box blank
                    options=[{"label": "Portland", "value": "Portland"}],
                    value="Portland", clearable=False, searchable=False,
                ), ",",
            ], className="city"),
            " ", html.Span("this week", className="this-week"),
        ]),
        html.Div(id="briefing", className="briefing"),
    ]),
    html.Aside(id="frost-note", className="note"),
], className="lead with-note")

picker = html.Section([
    html.Div([
        html.H2("Your plants"),
        dcc.Input(id="plant-search", type="search", placeholder="Search plants by name", debounce=False, className="plant-search"),
        html.Div([
            grid_filter("growing-season-filter", "Any season"),
            grid_filter("harvest-type-filter", "Any type"),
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
            columnDefs=grid_columns(False),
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
        html.P("Picks last until you close or reload the page."),
    ], className="note"),
], className="section with-note")

weather = html.Section([html.Div(id="rain"), html.Div(id="ten-days")], className="section weather")

sun_and_soil = html.Section([
    html.H3("Sun and soil"),
    html.P(id="sun-today", className="caption"),
    html.Div([
        dcc.Graph(id="daylight-chart", config={"displayModeBar": False}),
        dcc.Graph(id="temperature-chart", config={"displayModeBar": False}),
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
        " · Planting rules from ", html.A("OSU Extension", href="https://extension.oregonstate.edu"), " guides",
    ]),
    html.Div([html.A("How this works", href="/about"), " · ", html.A("Source on GitHub", href=GITHUB)]),
], className="footer")

layout = html.Div([
    dcc.Store(id="selected-plants-store", data=[]),
    dcc.Store(id="is-phone"),
    masthead,
    html.Main([
        lead,
        html.Section(id="six-weeks", className="section"),
        html.Section(id="year", className="section"),
        picker,
        weather,
        sun_and_soil,
    ]),
    footer,
], className="page")
