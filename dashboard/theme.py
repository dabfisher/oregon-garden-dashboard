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
    "muted":        "#6b5c48",
    # Darker versions for small text, which needs a contrast of 4.5 to 1
    "terracotta_text": "#a84e22",
    "slate_text":      "#3b6684",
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


def mark_date(fig, date, label, color, y, yanchor):
    """A dotted line at a date, with its label inside the plot. The label goes on
    whichever side has room, so it's never cut off at the edge."""
    fig.add_shape(
        type="line", xref="x", yref="paper", x0=str(date), x1=str(date), y0=0, y1=1,
        line=dict(color=color, width=1.5, dash="dot"),
    )
    late = date.month > 6
    fig.add_annotation(
        x=str(date), xref="x", y=y, yref="paper", yanchor=yanchor,
        text=label, showarrow=False, font=dict(size=11, color=color),
        xanchor="right" if late else "left", xshift=-4 if late else 4,
        bgcolor="rgba(250,248,244,0.85)",
    )
