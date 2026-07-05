"""Listing-row parser, against fixture HTML saved from the real site."""

from scrapy.http import HtmlResponse

from wrc_pipeline.scrapy_app.spiders.wrc import _clean_identifier, parse_listing_rows

BASE = "https://www.workplacerelations.ie/en/search/"


def _response(body: bytes) -> HtmlResponse:
    return HtmlResponse(url=BASE, body=body, encoding="utf-8")


def test_parses_real_rows(search_results_bytes):
    items = parse_listing_rows(_response(search_results_bytes), "WRC", "2024-01-01")
    # 2 real rows + 1 synthetic empty-date row = 3 parseable; malformed row skipped.
    assert len(items) == 3
    by_id = {i.identifier: i for i in items}

    adj = by_id["ADJ-00047352"]
    assert adj.doc_url == "https://www.workplacerelations.ie/en/cases/2024/january/adj-00047352.html"
    assert adj.body == "WRC"
    assert adj.partition_date == "2024-01-01"
    assert adj.published_date == "31/01/2024"
    assert adj.description  # party names captured


def test_ir_sc_identifier_is_despaced(search_results_bytes):
    items = parse_listing_rows(_response(search_results_bytes), "WRC", "2024-01-01")
    ids = {i.identifier for i in items}
    assert "IR-SC-00001785" in ids  # "IR - SC - 00001785" -> compact, filename-safe


def test_empty_date_parsed_as_none(search_results_bytes):
    items = parse_listing_rows(_response(search_results_bytes), "WRC", "2024-01-01")
    ud = next(i for i in items if i.identifier == "UD1234-2011")
    assert ud.published_date is None  # defensive: some old records have no date


def test_malformed_row_skipped(search_results_bytes):
    items = parse_listing_rows(_response(search_results_bytes), "WRC", "2024-01-01")
    # the row with no <h2 class="title"> link must not appear
    assert all(i.doc_url for i in items)


def test_clean_identifier():
    assert _clean_identifier("IR - SC - 00001785") == "IR-SC-00001785"
    assert _clean_identifier("ADJ-00047352") == "ADJ-00047352"
    assert _clean_identifier("  ADJ49297  ") == "ADJ49297"
    assert _clean_identifier("") == ""
