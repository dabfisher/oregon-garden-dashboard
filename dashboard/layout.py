# layout.py
# What is on the page and where; the callbacks fill it in

import dash_ag_grid as dag
from dash import dcc, html

from dashboard.theme import COLORS

GRID_THEME = f"""themeQuartz.withParams({{
    fontFamily: 'Lato, sans-serif', fontSize: 12, spacing: 5, cellHorizontalPadding: 4,
    accentColor: '{COLORS["forest"]}', borderColor: '{COLORS["border"]}',
    headerBackgroundColor: '{COLORS["panel"]}', headerTextColor: '{COLORS["text"]}',
    foregroundColor: '{COLORS["text"]}'
}})"""

# ── Layout ───────────────────────────────────────────────────────────────────
layout = html.Div([

    # ── Magazine header ──
    html.Div([
        html.Div([
            html.Div("Oregon", className="mag-flag-title"),
            html.Div("Garden", className="mag-flag-title"),
            html.Div(id="header-year", className="mag-flag-sub"),
        ], className="mag-flag"),

        html.Div(id="header-date", className="mag-date-block"),

        html.Div([
            html.Div("Viewing", className="mag-city-label"),
            dcc.Dropdown(
                id="city-dropdown",
                # Not empty: a value missing from the list sometimes left the box blank
                options=[{"label": "Portland", "value": "Portland"}],
                value="Portland",
                clearable=False,
                style={
                    "width": "200px",
                    "fontSize": "0.9rem",
                    "fontFamily": "Playfair Display, serif",
                }
            ),
        ], className="mag-city-block"),
    ], className="mag-header"),

    # ── Hidden stores ──
    dcc.Store(id="selected-plants-store", data=[]),
    dcc.Store(id="is-phone"),

    # ── Body ──
    html.Div([

        # ── Main column ──
        html.Div([

            # The answer first: what to do this week
            html.Div(id="this-week", className="week-panel"),

            # Today's stats bar
            html.Div(id="today-stats-bar", className="today-bar"),

            # Temp + Precip + Irrigation
            html.Div([
                html.Div([
                    html.Span("Temperature & Precipitation"),
                    html.Span("Last 30 Days · Weekly Averages"),
                ], className="sec-hed"),
                dcc.Graph(id="temp-precip-chart", config={"displayModeBar": False}),
                html.P(
                    "Gardens need about 1 inch of rain a week. Half an inch or more needs "
                    "light watering. From November to February, watering isn't needed.",
                    className="chart-note",
                ),
            ], className="chart-panel"),

            # 10-day forecast
            html.Div([
                html.Div([
                    html.Span("10-Day Forecast"),
                    html.Span("High · Low · Precipitation"),
                ], className="sec-hed"),
                dcc.Graph(id="forecast-chart", config={"displayModeBar": False}),
            ], className="chart-panel"),

            html.Hr(className="sec-divider"),

            # Planting Gantt
            html.Div([
                html.Div([
                    html.Span("Planting Windows"),
                    html.Span("Historical norm · Full year"),
                ], className="sec-hed"),
                dcc.Graph(id="gantt-chart", config={"displayModeBar": False}),
            ], className="chart-panel"),

            # Seasonal conditions
            html.Div([
                html.Div([
                    html.Span("Daylight"),
                    html.Span("Sunrise · Sunset · Twilight"),
                ], className="sec-hed"),
                dcc.Graph(id="daylight-chart", config={"displayModeBar": False}),
            ], className="chart-panel"),
            html.Div([
                html.Div([
                    html.Span("Temperature Through the Year"),
                    html.Span("Averages since 1940"),
                ], className="sec-hed"),
                dcc.Graph(id="temperature-chart", config={"displayModeBar": False}),
            ], className="chart-panel"),

        ], className="mag-main"),

        # ── Sidebar ──
        html.Div([

            # Freeze dates
            html.Div("❄ Freeze Dates", className="sb-sec-hed"),
            html.Div(id="freeze-card", className="freeze-card"),

            # What to plant this week
            html.Div("What to Plant This Week", className="sb-sec-hed"),
            html.Div(id="plant-cards", style={
                "display": "grid",
                "gridTemplateColumns": "1fr 1fr",
                "gap": "7px",
                "marginBottom": "16px",
            }),

            html.Hr(style={
                "border": "none",
                "borderTop": f"1px solid {COLORS['border']}",
                "margin": "16px 0",
            }),

            # Plant selection
            html.Div("Plant Selection", className="sb-sec-hed"),
            dcc.Input(
                id="plant-search", type="search", placeholder="Search plants",
                debounce=False, className="plant-search",
            ),
            dcc.Dropdown(
                id="growing-season-filter",
                placeholder="Filter by Season",
                clearable=True,
                style={"marginBottom": "7px", "fontSize": "0.78rem"},
            ),
            dcc.Dropdown(
                id="harvest-type-filter",
                placeholder="Filter by Type",
                clearable=True,
                style={"marginBottom": "7px", "fontSize": "0.78rem"},
            ),
            dcc.Dropdown(
                id="pollinator-filter",
                placeholder="Filter by Pollinator",
                options=[
                    {"label": "🐝 Attracts Bees",         "value": "🐝"},
                    {"label": "🦋 Attracts Butterflies",   "value": "🦋"},
                    {"label": "🌺 Attracts Hummingbirds",  "value": "🌺"},
                ],
                clearable=True,
                style={"marginBottom": "10px", "fontSize": "0.78rem"},
            ),
            dag.AgGrid(
                id="plant-grid",
                # Rows are tracked by name, so a selection survives sorting and filtering
                getRowId="params.data.Plant",
                columnDefs=[
                    # flex fills the space left over. On a slow load the grid can skip that
                    # step, so width is a fallback that still fits a phone (default: 200px).
                    {"field": "Plant", "flex": 1, "width": 72, "minWidth": 66, "wrapText": True, "autoHeight": True,
                     "cellStyle": {"lineHeight": "1.25", "paddingTop": "6px", "paddingBottom": "6px"}},
                    {"field": "Season", "width": 58},
                    {"field": "Type", "width": 76},
                    {"field": "Sow", "width": 44, "headerTooltip": "Sow direct, or weeks to start indoors"},
                    {"field": "Pollinators", "width": 68},
                ],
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
                    "suppressCellFocus": True,
                },
                style={"height": "380px", "marginBottom": "12px"},
            ),

            html.Div([
                html.Button("Export CSV", id="export-button", className="btn-export"),
                html.Button("Clear", id="clear-button", className="btn-clear"),
                dcc.Download(id="export-download"),
            ]),

        ], className="mag-sidebar"),

    ], className="mag-body"),

    # ── Footer: credits required by both data providers ──
    html.Footer([
        "Weather data by ",
        html.A("Open-Meteo.com", href="https://open-meteo.com", target="_blank", rel="noopener"),
        " (CC BY 4.0) · Powered by ",
        html.A("SunriseSunset.io", href="https://sunrisesunset.io", target="_blank", rel="noopener"),
    ], className="mag-footer"),
])
