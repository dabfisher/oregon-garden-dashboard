"""Checks every guide in content/guides, and the index built from them."""

import re
from datetime import date

import pytest

from dashboard import guides as shelf
from dashboard import layout

GUIDES = shelf.guides()


def words(node):
    """All the text in a Dash component."""
    if isinstance(node, (list, tuple)):
        return " ".join(map(words, node))
    return words(node.children) if hasattr(node, "children") else str(node or "")


@pytest.mark.parametrize("guide", GUIDES, ids=lambda g: g["slug"])
def test_guide(guide):
    assert re.fullmatch("[a-z0-9-]+", guide["slug"])
    page = words(layout.guide_page(guide, "F"))
    assert guide["title"] in page and guide["text"] in page
    assert f"Last checked {guide['checked']:%B} {guide['checked'].day}, {guide['checked'].year}." in page
    assert guide["checked"] <= date.today()
    body, sources = guide["text"].split("\n## Sources\n")
    assert len(re.findall(r"^- \[.+\]\(https://.+\)", sources, re.M)) >= 3
    # Every page the text links to is on the list, so a reader can find it again
    assert set(re.findall(r"\]\((https://[^)]+)\)", body)) <= set(re.findall(r"\]\((https://[^)]+)\)", sources))
    # Raw HTML wouldn't be drawn, and pictures aren't styled
    assert not re.search(r"<[a-z]|!\[", guide["text"])


def test_index_lists_every_guide_once():
    page = str(layout.guides_page())
    assert GUIDES and all(page.count(f"/guides/{g['slug']}'") == 1 for g in GUIDES)
    assert "There's no guide at that address" not in page
    assert "There's no guide at that address" in words(layout.guides_page(missing=True))


def test_twenty_guides_at_most():
    """A new guide takes a planned one's place, so its title comes off the planned list."""
    later = shelf.planned()
    assert len(GUIDES) + len(later) <= shelf.MOST
    assert {group for group, _ in later} <= set(shelf.GROUPS)
    titles = [title for _, title in later]
    assert len(set(titles)) == len(titles) and not {g["title"] for g in GUIDES} & set(titles)
    page = layout.guides_page()
    assert all(title in words(page) for title in titles)
    assert not any(f"A(children='{title}'" in str(page) for title in titles), "a planned guide is not a link"


def test_links_between_pages_work():
    here = {"/", "/planner", "/guides", "/about", "/#rain", *(f"/guides/{g['slug']}" for g in GUIDES)}
    for guide in GUIDES:
        assert set(re.findall(r"\]\((/[^)]*)\)", guide["text"])) <= here


@pytest.mark.parametrize("head, problem", [
    ("title: A\ngroup: Water\nsummary: B", "checked"),
    ("title: A\ngroup: Fish\nsummary: B\nchecked: 2026-12-24", "Fish"),
])
def test_bad_guide_is_caught(tmp_path, head, problem):
    path = tmp_path / "bad.md"
    path.write_text(f"---\n{head}\n---\nText", encoding="utf-8")
    with pytest.raises(ValueError, match="bad.md"):
        shelf.read_guide(path)
