# weather.py
# Temperature, rain and irrigation chart, and the 10-day forecast

from dash import callback, Input, Output
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import pandas as pd

from dashboard.helpers import get_con
from dashboard.theme import CHART_LAYOUT, COLORS


# ── Temp + Precip + Irrigation ────────────────────────────────────────────────
@callback(
    Output("temp-precip-chart", "figure"),
    Input("city-dropdown", "value")
)
def update_temp_precip(selected_city):
    if not selected_city:
        return {}

    con = get_con()
    # Try irrigation_tracker first for clean weekly data
    irr = con.execute("""
        SELECT week_start, total_rainfall, irrigation_status
        FROM irrigation_tracker
        WHERE city = ?
        ORDER BY week_start
    """, [selected_city]).df()

    # Weekly avg temps from six_weeks_weather (last 30 days)
    temps = con.execute("""
        SELECT
            DATE_TRUNC('week', date) AS week_start,
            AVG(temp_max) AS avg_high,
            AVG(temp_min) AS avg_low,
            SUM(precipitation) AS total_precip
        FROM six_weeks_weather
        WHERE city = ? AND date >= CURRENT_DATE - 30 AND date < CURRENT_DATE
        GROUP BY week_start
        ORDER BY week_start
    """, [selected_city]).df()
    con.close()

    if temps.empty:
        return {}

    temps["week_start"] = pd.to_datetime(temps["week_start"])
    temps["avg_high"]   = temps["avg_high"].round(1)
    temps["avg_low"]    = temps["avg_low"].round(1)
    temps["total_precip"] = temps["total_precip"].round(2)

    # Merge irrigation status
    if not irr.empty:
        irr["week_start"] = pd.to_datetime(irr["week_start"])
        temps = temps.merge(irr[["week_start", "total_rainfall", "irrigation_status"]],
                            on="week_start", how="left")
        temps["total_precip"] = temps["total_rainfall"].combine_first(temps["total_precip"])
        temps["irrigation_status"] = temps["irrigation_status"].fillna("Unknown")
    else:
        temps["irrigation_status"] = temps["total_precip"].apply(
            lambda x: "No irrigation needed" if x >= 0.5 else "Irrigation needed"
        )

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
        textfont=dict(color=COLORS["terracotta"], size=11, family="DM Mono"),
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
        textfont=dict(color=COLORS["slate"], size=11, family="DM Mono"),
    ), row=1, col=1)

    # Precip bars — color by irrigation status
    bar_colors = []
    for _, row in temps.iterrows():
        s = str(row["irrigation_status"]).lower()
        is_needed = "needed" in s and "no" not in s
        bar_colors.append(COLORS["terracotta"] if is_needed else COLORS["moss"])

    fig.add_trace(go.Bar(
        x=week_labels,
        y=temps["total_precip"],
        name="Weekly Precip (in)",
        marker_color=COLORS["slate"],
        marker_opacity=0.8,
        # Label inside bar if tall enough, handled via texttemplate
        texttemplate="%{y:.1f}\"",
        textposition="inside",
        insidetextanchor="middle",
        textfont=dict(size=10, family="DM Mono", color="white"),
        constraintext="none",
    ), row=2, col=1)

    # Irrigation status as colored annotations under each precip bar
    for i, (_, row) in enumerate(temps.iterrows()):
        s = str(row["irrigation_status"]).lower()
        is_needed = "needed" in s and "no" not in s
        fig.add_annotation(
            x=week_labels.iloc[i],
            y=-0.25,
            yref="y2",
            text="Needed" if is_needed else "OK ✓",
            showarrow=False,
            font=dict(
                size=9, family="Lato",
                color=COLORS["terracotta"] if is_needed else COLORS["forest"],
            ),
            bgcolor="#fff3ee" if is_needed else "#eef6ee",
            borderpad=2,
        )

    fig.update_layout(**CHART_LAYOUT)
    fig.update_layout(
        height=300,
        showlegend=True,
        legend=dict(orientation="h", y=1.05, x=0, font=dict(size=10)),
        margin=dict(l=10, r=10, t=20, b=50),
        bargap=0.3,
    )
    fig.update_yaxes(title_text="°F", row=1, col=1, gridcolor="#f0e8d8", zeroline=False)
    fig.update_yaxes(
        title_text="in", row=2, col=1,
        gridcolor="#f0e8d8", zeroline=False, rangemode="tozero",
        range=[0, temps["total_precip"].max() * 1.5] if temps["total_precip"].max() > 0 else [0, 1],
    )
    fig.update_xaxes(showgrid=False)

    return fig


# ── 10-day forecast ───────────────────────────────────────────────────────────
@callback(
    Output("forecast-chart", "figure"),
    Input("city-dropdown", "value")
)
def update_forecast_chart(selected_city):
    if not selected_city:
        return {}

    con = get_con()
    df = con.execute("""
        SELECT date, temp_max, temp_min, precipitation
        FROM six_weeks_weather
        WHERE city = ? AND date >= CURRENT_DATE
        ORDER BY date
        LIMIT 10
    """, [selected_city]).df()
    con.close()

    if df.empty:
        return {}

    df["date_str"]     = pd.to_datetime(df["date"]).dt.strftime("%b %d")
    df["temp_max"]     = df["temp_max"].round(0)
    df["temp_min"]     = df["temp_min"].round(0)
    df["precipitation"]= df["precipitation"].fillna(0).round(2)

    y_min = df["temp_min"].min()
    y_max = df["temp_max"].max()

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
        mode="lines", showlegend=False,
        line=dict(color=COLORS["terracotta"], width=1, dash="dot"),
        opacity=0.35,
    ))
    fig.add_trace(go.Scatter(
        x=df["date_str"], y=df["temp_min"],
        mode="lines", showlegend=False,
        line=dict(color=COLORS["slate"], width=1, dash="dot"),
        opacity=0.35,
    ))

    # High temps
    fig.add_trace(go.Scatter(
        x=df["date_str"], y=df["temp_max"],
        mode="text", name="High",
        text=[f"{int(v)}°" for v in df["temp_max"]],
        textposition="top center",
        textfont=dict(color=COLORS["terracotta"], size=14, family="DM Mono"),
    ))

    # Low temps
    fig.add_trace(go.Scatter(
        x=df["date_str"], y=df["temp_min"],
        mode="text", name="Low",
        text=[f"{int(v)}°" for v in df["temp_min"]],
        textposition="bottom center",
        textfont=dict(color=COLORS["slate"], size=14, family="DM Mono"),
    ))

    # Precip annotations below x-axis
    for _, row in df.iterrows():
        p = row["precipitation"]
        label = f"🌧 {p:.2f}\"" if p > 0.01 else "☁ —"
        color = COLORS["slate"] if p > 0.01 else COLORS["muted"]
        fig.add_annotation(
            x=row["date_str"],
            y=y_min - 5,
            text=label, showarrow=False,
            font=dict(size=9, color=color, family="Lato"),
        )

    fig.update_layout(**CHART_LAYOUT)
    fig.update_layout(
        height=190,
        showlegend=True,
        legend=dict(orientation="h", y=1.1, x=0, font=dict(size=10)),
        margin=dict(l=10, r=10, t=20, b=40),
        xaxis=dict(showgrid=False, zeroline=False),
        yaxis=dict(
            showgrid=True, gridcolor="#f0e8d8", zeroline=False,
            range=[y_min - 10, y_max + 10],
            tickfont=dict(size=9),
        ),
    )

    return fig
