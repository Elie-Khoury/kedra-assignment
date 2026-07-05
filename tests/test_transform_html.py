"""HTML content extraction for the transform step, against a real decision page."""

import pytest
from bs4 import BeautifulSoup

from wrc_pipeline.transform.html_clean import UnexpectedPageStructure, extract_decision_content


def test_extracts_decision_content_and_drops_chrome(decision_page_bytes):
    out = extract_decision_content(decision_page_bytes)
    soup = BeautifulSoup(out, "html.parser")

    # the decision body is kept ...
    assert soup.select_one("div.content") is not None
    assert soup.select_one("h1.page-title") is not None
    text = soup.get_text()
    assert "ADJUDICATION OFFICER" in text  # real decision heading

    # ... and site chrome is gone
    assert soup.select_one(".footer-nav") is None
    assert soup.select_one("#globalCookieBar") is None
    assert soup.select_one(".top-header") is None
    assert "Return to Search" not in text


def test_output_is_smaller_than_input(decision_page_bytes):
    out = extract_decision_content(decision_page_bytes)
    assert len(out) < len(decision_page_bytes)  # chrome really was removed


def test_missing_content_div_raises():
    with pytest.raises(UnexpectedPageStructure):
        extract_decision_content(b"<html><body><p>no content div here</p></body></html>")
