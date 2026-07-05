"""Month-window partitioning."""

from datetime import date

import pytest

from wrc_pipeline.partitions import month_windows


def test_single_month():
    windows = month_windows(date(2024, 1, 1), date(2024, 2, 1))
    assert len(windows) == 1
    w = windows[0]
    assert w.start == date(2024, 1, 1)
    assert w.end_exclusive == date(2024, 2, 1)
    assert w.label == "2024-01"
    assert w.partition_date == "2024-01-01"
    assert w.query_from == "01/01/2024"
    assert w.query_to == "31/01/2024"  # inclusive last day


def test_multiple_months_are_contiguous_and_half_open():
    windows = month_windows(date(2024, 1, 1), date(2024, 4, 1))
    assert [w.label for w in windows] == ["2024-01", "2024-02", "2024-03"]
    # each window's end is the next window's start (half-open, no gaps/overlaps)
    for earlier, later in zip(windows, windows[1:]):
        assert earlier.end_exclusive == later.start


def test_start_snaps_to_first_of_month():
    windows = month_windows(date(2024, 1, 15), date(2024, 3, 1))
    assert windows[0].start == date(2024, 1, 1)


def test_february_leap_year_last_day():
    windows = month_windows(date(2024, 2, 1), date(2024, 3, 1))
    assert windows[0].query_to == "29/02/2024"


def test_end_before_start_raises():
    with pytest.raises(ValueError):
        month_windows(date(2024, 2, 1), date(2024, 1, 1))
