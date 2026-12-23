# theme.py
# Colors and the chart style every figure shares

# ── Earthy PNW palette ───────────────────────────────────────────────────────
COLORS = {
    "bg":           "#f5f0e8",
    "panel":        "#ede8dc",
    "border":       "#c8b89a",
    "forest":       "#3a5c3a",
    "moss":         "#6b8f5e",
    "bark":         "#7a5c3a",
    "terracotta":   "#c4622d",
    "slate":        "#4a7a9b",
    "sage":         "#8aab7a",
    "gold":         "#c9a84c",
    "text":         "#2c2416",
    "muted":        "#7a6a54",
}

GANTT_COLORS = {
    "Cool Season": COLORS["slate"],
    "Warm Season": COLORS["terracotta"],
    "Perennial":   COLORS["sage"],
}

CHART_LAYOUT = dict(
    paper_bgcolor="white",
    plot_bgcolor="#faf8f4",
    font=dict(family="Lato, sans-serif", color=COLORS["text"], size=11),
    title_font=dict(family="Playfair Display, serif", size=15, color=COLORS["text"]),
    margin=dict(l=20, r=20, t=40, b=20),
    # Above the plot. Plotly grows the top margin to fit, so it can't cover data.
    legend=dict(
        orientation="h", x=0, xanchor="left", y=1.02, yanchor="bottom",
        bgcolor="rgba(245,240,232,0.8)",
        bordercolor=COLORS["border"],
        borderwidth=1,
        font=dict(size=11),
    )
)
