"""A month run reads only the order exports that can hold a line of the month."""

import datetime as dt

from kloudkart.orders import files_for_month
from kloudkart.sources import SourceFile


def f(name, lo, hi, nulls=0):
    return SourceFile(path=name, source="orders", contract="orders/platform", num_rows=1,
                      size_bytes=1, mtime=0.0, partition=name, ts_min=lo, ts_max=hi,
                      ts_nulls=nulls)


D = dt.datetime


def names(files, month):
    return [x.path for x in files_for_month(files, month)]


def test_keeps_the_month_its_re_export_and_the_clock_fix_hour():
    files = [
        f("oct", D(2025, 10, 1), D(2025, 10, 31, 23, 59)),
        f("nov", D(2025, 11, 1, 0, 3), D(2025, 12, 1, 0, 57)),        # app clock 1 h late
        f("nov-again", D(2025, 11, 1, 0, 3), D(2025, 12, 1, 0, 57)),  # re-export
        f("dec-late-hour", D(2025, 12, 1, 0, 30), D(2025, 12, 31)),   # may hold 30 Nov 23:30
        f("jan", D(2026, 1, 1), D(2026, 1, 31)),
    ]
    assert names(files, "2025-11") == ["nov", "nov-again", "dec-late-hour"]


def test_never_skips_a_file_it_cannot_judge():
    files = [
        f("no-stats", None, None, nulls=None),
        f("missing-order-times", D(2024, 1, 1), D(2024, 1, 2), nulls=3),
        f("far-away", D(2024, 1, 1), D(2024, 1, 2)),
    ]
    assert names(files, "2025-11") == ["no-stats", "missing-order-times"]
