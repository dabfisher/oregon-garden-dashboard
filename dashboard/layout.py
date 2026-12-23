# layout.py
# What is on the page and where; the callbacks fill it in

from dash import dash_table, dcc, html

from dashboard.theme import COLORS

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
                options=[],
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
                    html.Span("Seasonal Conditions"),
                    html.Span("Sunrise · Sunset · Twilight · Shallow Soil Temp"),
                ], className="sec-hed"),
                dcc.Graph(id="seasonal-chart", config={"displayModeBar": False}),
            ], className="chart-panel"),

        ], className="mag-main"),

        # ── Sidebar ──
        html.Div([

            # Freeze date callout
            html.Div([
                html.Div("❄ Average Last Freeze", className="sb-freeze-label"),
                html.Div(id="freeze-date-display", className="sb-freeze-date"),
                html.Div(id="freeze-date-sub", className="sb-freeze-sub"),
            ], className="sb-freeze"),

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
                    {"label": "🐝 Attracts Bees",         "value": "bees"},
                    {"label": "🦋 Attracts Butterflies",   "value": "butterflies"},
                    {"label": "🌺 Attracts Hummingbirds",  "value": "hummingbirds"},
                ],
                clearable=True,
                style={"marginBottom": "10px", "fontSize": "0.78rem"},
            ),
            dash_table.DataTable(
                id="plant-table",
                row_selectable="multi",
                selected_rows=[],
                style_table={
                    "overflowX": "auto",
                    "overflowY": "auto",
                    "maxHeight": "320px",
                    "border": f"1px solid {COLORS['border']}",
                    "borderRadius": "2px",
                    "marginBottom": "12px",
                },
                style_cell={
                    "fontFamily": "Lato, sans-serif",
                    "fontSize": "11px",
                    "padding": "6px 8px",
                    "color": COLORS["text"],
                    "backgroundColor": "white",
                    "border": f"1px solid {COLORS['border']}",
                    "maxWidth": "110px",
                    "whiteSpace": "normal",
                    "textAlign": "left",
                },
                style_header={
                    "fontFamily": "Lato, sans-serif",
                    "fontWeight": "700",
                    "backgroundColor": COLORS["panel"],
                    "color": COLORS["muted"],
                    "fontSize": "9px",
                    "letterSpacing": "0.08em",
                    "textTransform": "uppercase",
                    "border": f"1px solid {COLORS['border']}",
                    "textAlign": "left",
                },
                style_data_conditional=[{
                    "if": {"state": "selected"},
                    "backgroundColor": "#e8f4e8",
                    "border": f"1px solid {COLORS['moss']}",
                }],
                fixed_rows={"headers": True},
                page_size=500,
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
