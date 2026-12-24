# theme.py
# Light and dark for the two Plotly charts. Everything else follows the CSS variables.

from dash import clientside_callback, Input, Output

# Plotly draws with real colors, so the browser swaps each var(--name) for the one
# showing now. It runs again when the theme changes, without asking the server.
clientside_callback(
    """function(daylight, temperature, _) {
        const shown = getComputedStyle(document.documentElement);
        const paint = figure => !figure ? {} : JSON.parse(JSON.stringify(figure).replace(
            /var\\((--[a-z-]+)\\)/g, (_, name) => shown.getPropertyValue(name).trim()));
        return [paint(daylight), paint(temperature)];
    }""",
    Output("daylight-chart", "figure"),
    Output("temperature-chart", "figure"),
    Input("daylight-figure", "data"),
    Input("temperature-figure", "data"),
    Input("theme", "data"),
)

# The buttons arrive after the page's script has run. A unit clicked before that is sent on.
clientside_callback(
    """function(id) {
        window.gardenTheme.mark();
        window.gardenUnit.mark();
        if (window.gardenUnit.picked) window.dash_clientside.set_props("unit-store", {data: window.gardenUnit.picked});
        return window.dash_clientside.no_update;
    }""",
    Output("theme-control", "title"),
    Input("theme-control", "id"),
)
