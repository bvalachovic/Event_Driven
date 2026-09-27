"""Renders shared/templates/bell.html. Imported by App B and by the notifier."""

from __future__ import annotations

from pathlib import Path

from jinja2 import Environment, FileSystemLoader, select_autoescape

_env = Environment(
    loader=FileSystemLoader(Path(__file__).parent / "templates"),
    autoescape=select_autoescape(["html"]),
)


def render_bell(count: int) -> str:
    """Return the bell fragment as a single line of HTML.

    Collapsing the whitespace is not cosmetic. This fragment is sent over
    Server-Sent Events, where a blank line marks the end of a message. Keeping
    it to one line means the framing can never be confused by the content.
    """
    html = _env.get_template("bell.html").render(count=count)
    return " ".join(html.split())
