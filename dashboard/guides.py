# guides.py
# Reads the guides in content/guides. Each .md file is one guide, and its name is its
# address: raised-beds.md is at /guides/raised-beds. No Dash code.
#
# A file starts with four lines between two rows of ---:
#   title, group (one of GROUPS), summary (one line for the index) and checked (the day
#   its sources were last read, like 2026-12-24).
# In the text, a > quote becomes a margin note, {temp:50F} becomes a temperature in the
# reader's unit, and the last section is "## Sources".

from datetime import date
from pathlib import Path

FOLDER = Path(__file__).resolve().parent.parent / "content" / "guides"
GROUPS = ["Beds and soil", "Water", "Planting", "Care"]
MOST = 20  # finished and planned together: a new guide replaces a planned one


def read_guide(path):
    _, head, text = path.read_text(encoding="utf-8").split("---\n", 2)
    guide = dict(line.split(": ", 1) for line in head.strip().splitlines())
    if set(guide) != {"title", "group", "summary", "checked"} or guide["group"] not in GROUPS:
        raise ValueError(f"{path.name} needs a title, a summary, a checked date and a group from {GROUPS}")
    return {**guide, "checked": date.fromisoformat(guide["checked"]), "slug": path.stem, "text": text.strip()}


def guides():
    """Every finished guide, by title."""
    return sorted((read_guide(path) for path in FOLDER.glob("*.md")), key=lambda g: g["title"])


def planned():
    """[(group, title), ...] still to be written, in the order of planned.txt."""
    lines = (FOLDER / "planned.txt").read_text(encoding="utf-8").splitlines()
    return [tuple(line.split(": ", 1)) for line in lines if line]
