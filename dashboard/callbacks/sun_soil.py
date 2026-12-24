# sun_soil.py
# "Sun and soil": daylight, and air and soil temperature through the year

from dash import callback, Input, Output
import pandas as pd
import plotly.graph_objects as go

from dashboard import helpers
from dashboard.helpers import fmt_time, time_to_decimal
from dashboard.theme import CHART_LAYOUT, COLORS, SANS
from dashboard.units import exact, temp


def finish(fig, year, today, is_phone, **y_axis):
    """The parts both charts share: month names, no gridlines, and today's line."""
    fig.update_layout(**CHART_LAYOUT, height=260, margin=dict(l=36, r=4, t=22, b=24))
    fig.update_xaxes(range=[f"{year}-01-01", f"{year}-12-31"], tickformat="%b", ticklabelmode="period",
                     dtick="M3" if is_phone else "M2", showgrid=False, zeroline=False, fixedrange=True,
                     showline=True, linecolor=COLORS["ink"])
    fig.update_yaxes(showgrid=False, zeroline=False, fixedrange=True, **y_axis)
    fig.add_shape(type="line", x0=str(today), x1=str(today), yref="paper", y0=0, y1=1,
                  line=dict(color=COLORS["ink"], width=1.5))
    late = today.month > 6
    fig.add_annotation(x=str(today), yref="paper", y=1, yanchor="bottom", showarrow=False, text="<b>Today</b>",
                       xanchor="right" if late else "left", xshift=8 if late else -4,
                       font=dict(size=12, color=COLORS["ink"], family=SANS))


def label(fig, x, y, text, color, above=True):
    fig.add_annotation(x=x, y=y, text=text, showarrow=False, yanchor="bottom" if above else "top",
                       font=dict(size=12, color=color))


# Two charts, not one: hours and degrees need different scales, and sharing one
# plot made it look as if the lines crossing meant something.
@callback(
    Output("sun-today", "children"),
    Output("daylight-figure", "data"),
    Output("temperature-figure", "data"),
    Input("city-dropdown", "value"),
    Input("is-phone", "data"),
    Input("unit-store", "data"),
)
def update_sun_and_soil(city, is_phone, unit):
    if not city:
        return "", {}, {}
    con = helpers.get_con()
    df = con.execute("""
        SELECT date, sunrise, sunset, morning_twilight, evening_twilight,
               avg_shallow_soil_temp, avg_min_temp, avg_max_temp
        FROM daily_data WHERE city = ? ORDER BY date
    """, [city]).df()
    con.close()
    if df.empty:
        return "", {}, {}

    today = helpers.today()
    df["date"] = pd.to_datetime(df["date"])
    year = df["date"].dt.year.iloc[0]
    now = df[(df["date"].dt.month == today.month) & (df["date"].dt.day == today.day)]
    sentence = ""
    if len(now):
        rise, sets = now.iloc[0]["sunrise"], now.iloc[0]["sunset"]
        minutes = round((time_to_decimal(sets) - time_to_decimal(rise)) * 60)
        sentence = (f"Today the sun rises at {fmt_time(rise)} and sets at {fmt_time(sets)}: "
                    f"{minutes // 60} hours and {minutes % 60} minutes of daylight.")

    columns = ["sunrise", "sunset", "morning_twilight", "evening_twilight"]
    for col in columns:
        df[col + "_text"] = df[col].apply(fmt_time)  # shown on hover: nobody reads 7.83 as a time
        df[col] = df[col].apply(time_to_decimal)

    daylight = go.Figure()
    for col, name in zip(columns, ["Sunrise", "Sunset", "First light", "Last light"]):
        sun = col.startswith("sun")
        daylight.add_trace(go.Scatter(
            x=df["date"], y=df[col], customdata=df[col + "_text"], mode="lines", name=name,
            line=dict(color=COLORS["ink"] if sun else COLORS["muted"], width=2 if sun else 1, dash="solid" if sun else "dot"),
            hovertemplate=name + ", %{x|%b %-d}: %{customdata}<extra></extra>",
        ))
    longest = df.loc[df["sunset"].idxmax()]
    label(daylight, longest["date"], longest["sunrise"], "Sunrise", COLORS["ink"], above=False)
    label(daylight, longest["date"], longest["sunset"], "Sunset", COLORS["ink"])
    label(daylight, longest["date"], longest["morning_twilight"], "First light", COLORS["muted"])
    label(daylight, longest["date"], longest["evening_twilight"], "Last light", COLORS["muted"], above=False)
    finish(daylight, year, today, is_phone, range=[25.5, 1],  # morning at the top
           tickvals=[4, 8, 12, 16, 20], ticktext=["4 am", "8 am", "noon", "4 pm", "8 pm"])

    temperature = go.Figure()
    warmest = df.loc[df["avg_max_temp"].idxmax()]
    for col, name, color, text_color, above in [
        ("avg_max_temp", "High", COLORS["ink"], COLORS["ink"], True),
        ("avg_shallow_soil_temp", "Soil", COLORS["soil"], COLORS["ink"], False),  # words are never in color
        ("avg_min_temp", "Low", COLORS["muted"], COLORS["muted"], False),
    ]:
        # A week's average: the day-to-day wobble is noise, not information
        smooth = df[col].rolling(7, center=True, min_periods=1).mean()
        temperature.add_trace(go.Scatter(
            x=df["date"], y=exact(smooth, unit), customdata=smooth.map(lambda t: temp(t, unit)), mode="lines", name=name, line=dict(color=color, width=2),
            # The empty extra drops Plotly's own label, which is in the line's color
            hovertemplate=name + ", %{x|%b %-d}: %{customdata}<extra></extra>",
        ))
        label(temperature, warmest["date"], exact(smooth[warmest.name], unit), name, text_color, above)
    finish(temperature, year, today, is_phone, ticksuffix="°", nticks=5,
           range=[exact(df["avg_min_temp"].min() - 6, unit), exact(df["avg_max_temp"].max() + 10, unit)])
    return sentence, daylight, temperature
