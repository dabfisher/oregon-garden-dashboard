# units.py
# Every temperature on the site is written here, in °F or °C. The data stays in °F:
# this only changes how a number is shown. No Dash code.

import re

UNITS = ["F", "C"]


def degrees(fahrenheit, unit="F"):
    """A whole number in the reader's unit. °C starts from the whole °F, so both units
    agree about freezing: 0°C is always 32°F, never 32.6 rounded down."""
    whole = round(fahrenheit)
    return round((whole - 32) * 5 / 9) if unit == "C" else whole


def exact(fahrenheit, unit="F"):
    """For drawing a line, where rounding would show as steps. Takes a number or a column."""
    return (fahrenheit - 32) * 5 / 9 if unit == "C" else fahrenheit


def temp(fahrenheit, unit="F"):
    return f"{degrees(fahrenheit, unit)}°{unit}"


def fill(text, unit="F"):
    """Replaces each {temp:50F} in a guide with the temperature in the reader's unit."""
    return TOKEN.sub(lambda found: temp(int(found[1]), unit), text)


def both(text):
    """The same for /about, which is plain HTML: it holds both, and almanac.css shows one."""
    return TOKEN.sub(lambda found: "".join(
        f'<span class="in-{unit.lower()}">{temp(int(found[1]), unit)}</span>' for unit in UNITS), text)


TOKEN = re.compile(r"\{temp:(-?\d+)F\}")
