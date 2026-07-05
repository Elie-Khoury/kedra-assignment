"""PDF/DOC handling — the branch the all-HTML corpus never exercises.

The site currently serves only HTML decision pages, so these paths can't be
hit by a normal crawl. They're covered here with a synthetic PDF response so
the "download PDF as-is" (req 6a) and "don't transform PDFs" (req 6c-i)
behaviour is verified regardless.
"""

from scrapy.http import HtmlResponse, Response

from wrc_pipeline.models import DecisionItem
from wrc_pipeline.scrapy_app.spiders.wrc import DecisionsSpider
from wrc_pipeline.transform.html_clean import clean_document

PDF_BYTES = b"%PDF-1.4\n1 0 obj<<>>endobj\ntrailer<<>>\n%%EOF"


def _spider() -> DecisionsSpider:
    # download="false" avoids any Mongo/network setup; parse_document uses no
    # spider state, so this is a pure offline construction.
    return DecisionsSpider(start="2024-01-01", end="2024-02-01", bodies="WRC", download="false")


def test_parse_document_handles_pdf_binary_response():
    # A PDF comes back as a binary Response (NOT a TextResponse -> no .css()).
    # parse_document must not choke on it (regression: it used to call
    # response.css() unconditionally).
    item = DecisionItem(
        identifier="ADJ-99999", doc_url="https://x/adj-99999.pdf",
        body="WRC", partition_date="2024-01-01",
    )
    resp = Response(
        url="https://x/adj-99999.pdf",
        body=PDF_BYTES,
        headers={"Content-Type": "application/pdf"},
    )
    out = list(_spider().parse_document(resp, item))
    assert len(out) == 1
    got = out[0]
    assert got.file_ext == "pdf"
    assert got.content_type.startswith("application/pdf")
    assert got.raw_bytes == PDF_BYTES        # stored as-is (req 6a)
    assert got.title is None                 # no HTML title extraction attempted


def test_parse_document_still_extracts_html_title(decision_page_bytes):
    item = DecisionItem(
        identifier="ADJ-00047352", doc_url="https://x/adj.html",
        body="WRC", partition_date="2024-01-01",
    )
    resp = HtmlResponse(url="https://x/adj.html", body=decision_page_bytes, encoding="utf-8",
                        headers={"Content-Type": "text/html; charset=utf-8"})
    out = list(_spider().parse_document(resp, item))
    assert out[0].file_ext == "html"
    assert out[0].title  # decision heading captured for HTML


def test_transform_passes_pdf_through_untouched():
    assert clean_document(PDF_BYTES, "application/pdf") == PDF_BYTES


def test_transform_cleans_html(decision_page_bytes):
    out = clean_document(decision_page_bytes, "text/html; charset=utf-8")
    assert len(out) < len(decision_page_bytes)  # chrome stripped
    assert b"ADJUDICATION OFFICER" in out
