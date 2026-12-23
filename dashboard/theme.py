# theme.py
# The almanac's colors and fonts, used by the CSS and by the Plotly charts

# Color only where it means something. Everything else is ink on paper.
COLORS = {
    "ground":     "#FBFAF7",
    "ink":        "#1B1D1A",
    "muted":      "#5E625A",
    "rule":       "#D8D5CC",
    "rule-light": "#E6E3DA",
    "frost":      "#2F5D8A",  # frost, cold and rain
    "frost-tint": "rgba(47,93,138,0.14)",
    "soil":       "#A86B1E",  # soil, heat and dry weeks: lines and bars only
    "soil-text":  "#955E19",  # the same, darker: small text needs 4.5 to 1
    "outside":    "#3F6B3A",  # plant outside
    "outside-tint": "rgba(63,107,58,0.12)",
}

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
