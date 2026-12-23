# weather.py
# Temperature, rain and irrigation chart, and the 10-day forecast

from datetime import timedelta

from dash import callback, Input, Output
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import pandas as pd

from dashboard import helpers
from dashboard.theme import CHART_LAYOUT, COLORS


# ── Watering labels ───────────────────────────────────────────────────────────
# Oregon's rainy season: beds don't need watering, however dry one week is.
WINTER_MONTHS = (11, 12, 1, 2)

WATERING_COLORS = {
    "OK ✓":   COLORS["moss"],
    "Light":  COLORS["gold"],
    "Needed": COLORS["terracotta"],
    "Not needed<br>in winter": COLORS["slate"],
}
WATERING_LEGEND = {
    "OK ✓":   "no watering needed",
    "Light":  "light watering needed",
    "Needed": "watering needed",
    "Not needed<br>in winter": "not needed in winter",
}


def watering_label(irrigation_status, month):
    """Short label for a week. model.py sets the status from inches of rain."""
    if month in WINTER_MONTHS:
        return "Not needed<br>in winter"
    return {
        "No irrigation needed": "OK ✓",
        "Light irrigation needed": "Light",
        "Irrigation needed": "Needed",
    }[irrigation_status]


# ── Temp + Precip + Irrigation ────────────────────────────────────────────────
@callback(
    Output("temp-precip-chart", "figure"),
    Input("city-dropdown", "value"),
    Input("is-phone", "data"),
)
def update_temp_precip(selected_city, is_phone):
    if not selected_city:
        return {}

    today = helpers.today()
    monday = today - timedelta(days=today.weekday())
    con = helpers.get_con()
    # Only full weeks: a part week always looks dry, so it would say "Needed"
    # whatever the weather. This week counts, because the forecast completes it.
    # The start date keeps an old saved forecast from posing as the last 30 days.
    temps = con.execute("""
        SELECT
            DATE_TRUNC('week', w.date)::DATE AS week_start,
            AVG(w.temp_max) AS avg_high,
            AVG(w.temp_min) AS avg_low,
            ANY_VALUE(i.total_rainfall) AS total_precip,
            ANY_VALUE(i.irrigation_status) AS irrigation_status
        FROM six_weeks_weather w
        JOIN irrigation_tracker i
          ON i.city = w.city AND i.week_start = DATE_TRUNC('week', w.date)
        WHERE w.city = ? AND w.date >= ?
        GROUP BY DATE_TRUNC('week', w.date)
        HAVING COUNT(w.precipitation) = 7 AND MIN(w.date) <= ?
        ORDER BY 1
    """, [selected_city, monday - timedelta(weeks=4), today]).df()
    con.close()

    if temps.empty:
        return {}

    temps["week_start"] = pd.to_datetime(temps["week_start"])
    temps["avg_high"]   = temps["avg_high"].round(1)
    temps["avg_low"]    = temps["avg_low"].round(1)
    temps["total_precip"] = temps["total_precip"].round(2)

    week_labels = temps["week_start"].dt.strftime("%b %d")

    # Subplots: temp on top (row 1), precip on bottom (row 2)
    fig = make_subplots(
        rows=2, cols=1,
        row_heights=[0.60, 0.40],
        shared_xaxes=True,
        vertical_spacing=0.03,
        subplot_titles=("", ""),
    )

    # Avg high
    fig.add_trace(go.Scatter(
        x=week_labels, y=temps["avg_high"],
        mode="lines+markers+text",
        name="Avg High",
        line=dict(color=COLORS["terracotta"], width=2),
        marker=dict(color=COLORS["terracotta"], size=9),
        text=[f"{v:.0f}°" for v in temps["avg_high"]],
        textposition="top center",
        textfont=dict(color=COLORS["terracotta_text"], size=11, family="DM Mono"),
    ), row=1, col=1)

    # Avg low
    fig.add_trace(go.Scatter(
        x=week_labels, y=temps["avg_low"],
        mode="lines+markers+text",
        name="Avg Low",
        line=dict(color=COLORS["slate"], width=2),
        marker=dict(color=COLORS["slate"], size=9),
        text=[f"{v:.0f}°" for v in temps["avg_low"]],
        textposition="bottom center",
        textfont=dict(color=COLORS["slate_text"], size=11, family="DM Mono"),
    ), row=1, col=1)

    # Rain bars: one trace per watering status, so the legend explains the colors
    temps["watering"] = [
        watering_label(status, week.month)
        for status, week in zip(temps["irrigation_status"], temps["week_start"])
    ]
    for label, color in WATERING_COLORS.items():
        weeks = temps[temps["watering"] == label]
        if weeks.empty:
            continue
        # Phone bars are about 45px apart, so "Not needed" would touch its neighbor
        shown = label.replace("Not needed", "Not<br>needed") if is_phone else label
        fig.add_trace(go.Bar(
            x=weeks["week_start"].dt.strftime("%b %d"),
            y=weeks["total_precip"],
            name=f"Rain: {WATERING_LEGEND[label]}",
            marker_color=color,
            # Above the bar, so a dry week's label still has room
            text=[f'{v:.1f}"<br>{shown}' for v in weeks["total_precip"]],
            textposition="outside",
            textfont=dict(size=11, color=COLORS["text"]),
            cliponaxis=False,
            constraintext="none",  # or Plotly shrinks the text to fit narrow bars
            hovertemplate="%{x}: %{y:.2f} in<extra></extra>",
        ), row=2, col=1)

    fig.update_layout(**CHART_LAYOUT)
    fig.update_layout(
        height=440 if is_phone else 380,
        showlegend=True,
        margin=dict(l=10, r=10, t=20, b=30),
        bargap=0.3,
    )
    # Extra room above and below, so the number on the end point isn't cut off
    low, high = temps["avg_low"].min(), temps["avg_high"].max()
    room = max(5, (high - low) * 0.25)
    fig.update_yaxes(title_text="°F", row=1, col=1, gridcolor="#f0e8d8", zeroline=False,
                     range=[low - room, high + room])
    fig.update_yaxes(
        title_text="in", row=2, col=1,
        gridcolor="#f0e8d8", zeroline=False, rangemode="tozero",
        range=[0, max(1, temps["total_precip"].max()) * (2 if is_phone else 1.7)],
    )
    fig.update_xaxes(
        showgrid=False, categoryorder="array", categoryarray=list(week_labels),
    )

    return fig


# ── 10-day forecast ───────────────────────────────────────────────────────────
@callback(
    Output("forecast-chart", "figure"),
    Input("city-dropdown", "value"),
    Input("is-phone", "data"),
)
def update_forecast_chart(selected_city, is_phone):
    if not selected_city:
        return {}

    con = helpers.get_con()
    df = con.execute("""
        SELECT date, temp_max, temp_min, precipitation
        FROM six_weeks_weather
        WHERE city = ? AND date >= ? AND temp_max IS NOT NULL AND temp_min IS NOT NULL
        ORDER BY date
        LIMIT 10
    """, [selected_city, helpers.today()]).df()
    con.close()

    if df.empty:
        return {}

    df["date_str"]     = pd.to_datetime(df["date"]).dt.strftime("%b %d")
    df["temp_max"]     = df["temp_max"].round(0)
    df["temp_min"]     = df["temp_min"].round(0)
    df["precipitation"]= df["precipitation"].fillna(0).round(2)

    y_min = df["temp_min"].min()
    y_max = df["temp_max"].max()

    gap = (y_max - y_min + 20) * 0.02  # lifts the numbers off their line

    fig = go.Figure()

    # Alternating column background shading
    for i in range(len(df)):
        if i % 2 == 0:
            fig.add_vrect(
                x0=i - 0.5, x1=i + 0.5,
                fillcolor="#f8f4ec", opacity=0.6, line_width=0,
                layer="below",
            )

    # Dashed connecting lines (behind text)
    fig.add_trace(go.Scatter(
        x=df["date_str"], y=df["temp_max"],
        mode="lines", name="High",
        line=dict(color=COLORS["terracotta"], width=1.5, dash="dot"),
    ))
    fig.add_trace(go.Scatter(
        x=df["date_str"], y=df["temp_min"],
        mode="lines", name="Low",
        line=dict(color=COLORS["slate"], width=1.5, dash="dot"),
    ))

    # High temps
    fig.add_trace(go.Scatter(
        x=df["date_str"], y=df["temp_max"] + gap,
        mode="text", name="High", showlegend=False, hoverinfo="skip",
        text=[f"{int(v)}°" for v in df["temp_max"]],
        textposition="top center",
        textfont=dict(color=COLORS["terracotta_text"], size=11 if is_phone else 14, family="DM Mono"),
    ))

    # Low temps
    fig.add_trace(go.Scatter(
        x=df["date_str"], y=df["temp_min"] - gap,
        mode="text", name="Low", showlegend=False, hoverinfo="skip",
        text=[f"{int(v)}°" for v in df["temp_min"]],
        textposition="bottom center",
        textfont=dict(color=COLORS["slate_text"], size=11 if is_phone else 14, family="DM Mono"),
    ))

    # Precip annotations below x-axis
    for _, row in df.iterrows():
        p = row["precipitation"]
        if is_phone:  # ten columns, about 30px each
            label = f'{p:.1f}"' if p > 0.01 else "—"
        else:
            label = f'🌧 {p:.2f}"' if p > 0.01 else "☁ —"
        color = COLORS["slate_text"] if p > 0.01 else COLORS["muted"]
        fig.add_annotation(
            x=row["date_str"],
            y=y_min - 8,
            text=label, showarrow=False,
            font=dict(size=11, color=color, family="Lato"),
        )

    fig.update_layout(**CHART_LAYOUT)
    fig.update_layout(
        height=230,
        showlegend=True,
        margin=dict(l=10, r=10, t=20, b=30),
        # Every third day on a phone, so the labels stay level and readable
        xaxis=dict(showgrid=False, zeroline=False, tickangle=0,
                   tickvals=list(df["date_str"][::3 if is_phone else 1])),
        yaxis=dict(
            showgrid=True, gridcolor="#f0e8d8", zeroline=False,
            range=[y_min - 11, y_max + 9],
            tickfont=dict(size=11),
        ),
    )

    return fig
