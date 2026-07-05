"""Shared test fixtures."""

from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def decision_page_bytes() -> bytes:
    return (FIXTURES / "decision_page.html").read_bytes()


@pytest.fixture
def search_results_bytes() -> bytes:
    return (FIXTURES / "search_results.html").read_bytes()
