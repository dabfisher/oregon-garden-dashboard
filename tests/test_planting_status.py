"""Checks on the status each plant card shows, on made-up windows and dates."""

import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from dashboard.planting_status import at_risk, deadline, frost_warning, plant_actions  # noqa: E402

TOMATO = {"planting_pattern": "one_window", "direct_sow": False, "min_viable_temp_f": 50}
BEAN = {"planting_pattern": "repeat_sowing", "direct_sow": True, "min_viable_temp_f": 50}
BROCCOLI = {"planting_pattern": "spring_and_fall", "direct_sow": False, "min_viable_temp_f": 25}
GARLIC = {"planting_pattern": "fall_planted", "direct_sow": True, "min_viable_temp_f": 10}


def window(kind, start, last, indoor=None, every=None, status="ok"):
    return {"window_type": kind, "outdoor_start": start, "last_planting_date": last,
            "indoor_start": indoor, "repeat_every_weeks": every, "status": status}


def d(month, day):
    return date(2026, month, day)


def statuses(plant, windows, today):
    return [status for status, _ in plant_actions(plant, windows, today)]


def test_tomato_through_the_year():
    windows = [window("Main", d(5, 17), d(7, 13), indoor=d(4, 5))]
    assert statuses(TOMATO, windows, d(3, 1)) == ["Not yet: starts Apr 5"]
    assert statuses(TOMATO, windows, d(4, 5)) == ["Start indoors"]
    assert statuses(TOMATO, windows, d(5, 17)) == ["Transplant outside"]
    assert statuses(TOMATO, windows, d(7, 13)) == ["Transplant outside"]
    assert statuses(TOMATO, windows, d(7, 14)) == ["Too late this year"]


def test_seeds_started_too_late_are_not_suggested():
    """Bend peppers: 8 weeks indoors, but only 11 days to transplant. Seeds
    started after April 18 would miss the last planting date."""
    windows = [window("Main", d(6, 2), d(6, 13), indoor=d(4, 7))]
    assert statuses(TOMATO, windows, d(4, 18)) == ["Start indoors"]
    status, reason = plant_actions(TOMATO, windows, d(4, 19))[0]
    assert status == "Not yet: starts Jun 2" and "seedling" in reason


def test_days_at_risk_of_heat_say_so():
    lettuce = {"planting_pattern": "spring_and_fall", "direct_sow": True, "min_viable_temp_f": 28}
    spring = {**window("Spring", d(4, 5), d(4, 29)), "risky_from": d(4, 12)}
    assert plant_actions(lettuce, [spring], d(4, 11)) == [("Sow outside", "By Apr 11, or by Apr 29 at risk of heat")]
    assert plant_actions(lettuce, [spring], d(4, 12)) == [("Sow outside", "By Apr 29, at risk of heat")]
    assert [at_risk([spring], day) for day in (d(4, 11), d(4, 12), d(4, 29), d(4, 30))] == [False, True, True, False]
    # A spring that's a gamble from the first day
    gamble = {**spring, "risky_from": d(4, 5)}
    assert deadline(gamble, d(3, 1)) == "Apr 29, at risk of heat"


def test_repeat_sowing_is_due_after_one_interval():
    windows = [window("Main", d(5, 1), d(7, 30), every=2)]
    assert statuses(BEAN, windows, d(5, 14)) == ["Sow outside"]
    assert statuses(BEAN, windows, d(5, 15)) == ["Sow again"]


def test_fall_seeds_show_while_spring_planting_is_open():
    windows = [window("Spring", d(3, 16), d(6, 29), indoor=d(2, 2)),
               window("Fall", d(6, 30), d(8, 24), indoor=d(5, 19))]
    assert statuses(BROCCOLI, windows, d(6, 1)) == ["Transplant outside", "Start indoors"]
    assert statuses(BROCCOLI, windows, d(7, 1)) == ["Plant for fall"]


def test_tubers_are_not_called_seeds():
    dahlia = {"planting_pattern": "bulb", "direct_sow": False, "min_viable_temp_f": 40}
    windows = [window("Main", d(6, 2), d(6, 13), indoor=d(4, 7))]
    assert plant_actions(dahlia, windows, d(3, 1)) == [("Not yet: starts Apr 7", "Start indoors")]
    assert plant_actions(dahlia, windows, d(5, 1)) == [("Not yet: starts Jun 2", "Plant outside")]


def test_garlic_is_for_next_year():
    windows = [window("Fall", d(10, 16), d(12, 15))]
    status, reason = plant_actions(GARLIC, windows, d(11, 1))[0]
    assert status == "Plant for fall" and "next year" in reason


def test_no_window_says_why():
    short = [window("None", None, None, status="season too short or cool")]
    marginal = [window("None", None, None, status="marginal: choose early varieties and protect")]
    assert plant_actions(TOMATO, short, d(6, 1)) == [("Season too short or cool", "")]
    assert plant_actions(TOMATO, marginal, d(6, 1)) == [("Marginal", "Choose early varieties and protect")]


def test_frost_warning_uses_each_plants_limit():
    """A light frost matters to tomatoes but not to garlic."""
    forecast = [(d(5, 20), 40), (d(5, 21), 31)]
    assert frost_warning(TOMATO, forecast) == "31°F forecast May 21: wait"
    assert frost_warning(GARLIC, forecast) is None
