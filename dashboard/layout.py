# layout.py
# What is on the page and where; the callbacks fill it in

from dash import dcc, html

GITHUB = "https://github.com/dabfisher/oregon-garden-dashboard"

masthead = html.Header([
    html.Div("The Garden Almanac · Oregon", className="masthead-name"),
    html.Div([html.Span(id="header-date")]),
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
            " this week",
        ]),
        html.Div(id="briefing", className="briefing"),
    ]),
    html.Aside(id="frost-note", className="note"),
], className="lead with-note")

# Credits are required by both data providers
footer = html.Footer([
    html.Div([
        "Weather data by ", html.A("Open-Meteo.com", href="https://open-meteo.com"),
        " (", html.A("CC BY 4.0", href="https://creativecommons.org/licenses/by/4.0/"), ") · Powered by ",
        html.A("SunriseSunset.io", href="https://sunrisesunset.io"),
        " · Planting rules from ", html.A("OSU Extension", href="https://extension.oregonstate.edu"), " guides",
    ]),
    html.Div([html.A("Source on GitHub", href=GITHUB)]),
], className="footer")

layout = html.Div([
    dcc.Store(id="selected-plants-store", data=[]),
    dcc.Store(id="is-phone"),
    masthead,
    html.Main([
        lead,
        html.Section(id="six-weeks", className="section"),
        html.Section(id="year", className="section"),
    ]),
    footer,
], className="page")
