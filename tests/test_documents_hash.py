"""Canonicalization + hashing: the core of idempotent change detection."""

import hashlib

from wrc_pipeline.documents import canonicalize_document, is_html
from wrc_pipeline.storage.objectstore import ext_for_content_type, landing_key

HTML = "text/html; charset=utf-8"

# The two real render-timing comment variants observed live on the same page.
_BODY = b"<html><body><div class='content'>Decision text</div>"
PAGE_UNCACHED = _BODY + b"<!-- Elapsed time: 0.2655999 -->"
PAGE_CACHED = _BODY + b"<!-- cached or not being index.aspx page --><!-- Elapsed time: 0 -->"


def _sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def test_volatile_comment_makes_raw_hashes_differ():
    # This is the bug the canonicalization fixes: raw bytes differ per request.
    assert _sha(PAGE_UNCACHED) != _sha(PAGE_CACHED)


def test_canonicalized_hashes_are_stable_across_render_state():
    a = canonicalize_document(PAGE_UNCACHED, HTML)
    b = canonicalize_document(PAGE_CACHED, HTML)
    assert a == b
    assert _sha(a) == _sha(b)  # idempotent hashing regardless of cache/timing


def test_canonicalize_preserves_decision_content():
    out = canonicalize_document(PAGE_UNCACHED, HTML)
    assert b"Decision text" in out
    assert b"Elapsed time" not in out


def test_non_html_passed_through_untouched():
    pdf = b"%PDF-1.7 ... <!-- Elapsed time: 9 -->"  # comment-like bytes in a PDF stay
    assert canonicalize_document(pdf, "application/pdf") == pdf


def test_is_html():
    assert is_html("text/html; charset=utf-8")
    assert not is_html("application/pdf")
    assert not is_html(None)


def test_ext_for_content_type():
    assert ext_for_content_type("text/html; charset=utf-8") == "html"
    assert ext_for_content_type("application/pdf") == "pdf"
    assert ext_for_content_type("application/msword") == "doc"
    assert ext_for_content_type(None) == "bin"
    assert ext_for_content_type("application/x-unknown") == "bin"


def test_landing_key_is_content_addressed():
    assert landing_key("WRC", "ADJ-1", "deadbeef", "html") == "WRC/ADJ-1/deadbeef.html"
