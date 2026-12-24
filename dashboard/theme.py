# theme.py
# The almanac's colors and fonts, used by the CSS and by the Plotly charts

# Color only where it means something. Everything else is ink on paper.
# These two sets are the only place colors are written. They become CSS variables.
LIGHT = {
    "ground":     "#FBFAF7",
    "ink":        "#1B1D1A",
    "muted":      "#5E625A",
    "rule":       "#D8D5CC",
    "rule-light": "#E6E3DA",
    "frost":      "#2F5D8A",  # frost and freezing nights, and nothing else
    "frost-tint": "rgba(47,93,138,0.14)",
    "soil":       "#A86B1E",  # soil, heat and dry weeks: lines and bars only
    "soil-text":  "#955E19",  # the same, darker: small text needs 4.5 to 1
    "outside":    "#3F6B3A",  # plant outside, and plants in the bed
    "outside-tint": "rgba(63,107,58,0.12)",
}
DARK = {
    "ground":     "#161813",
    "ink":        "#E9E7DF",
    "muted":      "#A2A69B",
    "rule":       "#3A3D35",
    "rule-light": "#2A2D26",
    "frost":      "#86AEDB",
    "frost-tint": "rgba(134,174,219,0.16)",
    "soil":       "#D9A35A",
    "soil-text":  "#D9A35A",
    "outside":    "#86B77A",
    "outside-tint": "rgba(134,183,122,0.14)",
}

# What the rest of the code uses: COLORS["ink"] is "var(--ink)", whichever set is showing.
# Plotly can't read variables, so callbacks/theme.py fills them in for the charts.
COLORS = {name: f"var(--{name})" for name in LIGHT}


def css_variables(colors, scheme):
    return " ".join(f"--{name}: {value};" for name, value in colors.items()) + f" color-scheme: {scheme};"


SERIF = "Newsreader, Georgia, serif"
SANS = "'Instrument Sans', Arial, sans-serif"

FONTS_URL = (
    "https://fonts.googleapis.com/css2?family=Instrument+Sans:wght@400;600"
    "&family=Newsreader:ital,opsz,wght@0,6..72,400;0,6..72,500;1,6..72,400&display=swap"
)

CHART_LAYOUT = dict(
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(0,0,0,0)",
    font=dict(family=SANS, color=COLORS["muted"], size=12),
    showlegend=False,
    hoverlabel=dict(bgcolor=COLORS["ground"], bordercolor=COLORS["rule"],
                    font=dict(family=SANS, size=13, color=COLORS["ink"])),
)
