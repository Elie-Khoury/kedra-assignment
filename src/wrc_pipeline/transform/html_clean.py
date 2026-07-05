"""Extract just the decision content from a landing HTML page.

Confirmed by inspecting a live decision page (see ARCHITECTURE.md recon): the
content sits in ``<h1 class="page-title">`` (the reference number heading)
immediately followed by a sibling ``<div class="content">`` containing the
whole decision body. Everything else on the page (top nav, logo header,
cookie banner, footer, "Return to Search" link) is site chrome we drop, per
the assignment's "Relevant content" screenshot.

Hand-targeting these two selectors is simpler and easier to defend for a
single known site than a general-purpose boilerplate remover like
``trafilatura`` (mentioned in GUIDE.md as the alternative for a less
predictable corpus).
"""

from __future__ import annotations

from bs4 import BeautifulSoup

from wrc_pipeline.documents import is_html

CONTENT_SELECTOR = "div.content"
TITLE_SELECTOR = "h1.page-title"


def clean_document(raw: bytes, content_type: str | None) -> bytes:
    """Transform-step content rule (requirement 6-c-i/ii).

    HTML -> keep only the decision content (chrome stripped). PDF/DOC/anything
    else -> passed through untouched. Isolated as a pure function so both
    branches are directly unit-testable.
    """
    if is_html(content_type):
        return extract_decision_content(raw)
    return raw


class UnexpectedPageStructure(Exception):
    """Raised when a decision page doesn't match the expected DOM shape.

    Surfaced to the caller (not swallowed) so a transform run fails loudly
    on a page it can't confidently clean, rather than silently emitting an
    empty or wrong document.
    """


def extract_decision_content(raw_html: bytes) -> bytes:
    """Return a minimal, self-contained HTML document with just the decision.

    Keeps the reference-number heading and the decision body; drops all
    navigation/header/footer chrome.
    """
    soup = BeautifulSoup(raw_html, "html.parser")

    content = soup.select_one(CONTENT_SELECTOR)
    if content is None:
        raise UnexpectedPageStructure(f"no {CONTENT_SELECTOR!r} found in page")

    title_tag = soup.select_one(TITLE_SELECTOR)
    title_html = str(title_tag) if title_tag is not None else ""

    cleaned = BeautifulSoup("<html><head></head><body></body></html>", "html.parser")
    if title_tag is not None:
        cleaned.body.append(BeautifulSoup(title_html, "html.parser"))
    cleaned.body.append(BeautifulSoup(str(content), "html.parser"))

    return cleaned.encode("utf-8")
