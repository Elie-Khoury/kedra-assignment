"""Document canonicalization for stable content hashing.

WHY this exists: WRC decision pages end with a server render-timing comment
whose value changes on every request, e.g.::

    <!-- Elapsed time: 0.2655999 -->
    <!-- cached or not being index.aspx page --><!-- Elapsed time: 0 -->

Hashing the raw bytes would therefore see every re-fetch as a "change",
defeating idempotency (requirement 9). We strip this non-content boilerplate at
ingest and then both store AND hash the canonical form — so ``file_hash`` still
equals ``sha256`` of the stored file (requirement 8) and re-runs are true no-ops.

Only these known volatile comments are removed; the decision content itself is
untouched. PDFs/DOCs are binary and returned as-is.
"""

from __future__ import annotations

import re

# Trailing render-timing / cache-state comments injected by the site framework.
_VOLATILE_COMMENTS = [
    re.compile(rb"<!--\s*Elapsed time:[^>]*-->"),
    re.compile(rb"<!--\s*cached or not being[^>]*-->"),
]


def is_html(content_type: str | None) -> bool:
    return bool(content_type) and content_type.split(";", 1)[0].strip().lower() == "text/html"


def canonicalize_document(raw: bytes, content_type: str | None) -> bytes:
    """Return bytes suitable for stable hashing + storage.

    For HTML, strip the volatile render-timing comments; otherwise return
    ``raw`` unchanged.
    """
    if not is_html(content_type):
        return raw
    out = raw
    for pattern in _VOLATILE_COMMENTS:
        out = pattern.sub(b"", out)
    return out
