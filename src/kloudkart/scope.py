"""The scope of a run: the whole history (scope=None) or one month ("2025-11").

A full rebuild and a one-month reprocess run the same code. Only the scope
differs, and every place that depends on it uses the helpers here.
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import Column
from pyspark.sql import functions as F

from . import config as C


def month_bounds(month: str) -> tuple[dt.datetime, dt.datetime]:
    """First moment of the month and first moment of the next month."""
    year, mon = (int(x) for x in month.split("-"))
    start = dt.datetime(year, mon, 1)
    end = dt.datetime(year + (mon == 12), mon % 12 + 1, 1)  # noqa: PLR2004 - December rolls into next year
    return start, end


def in_scope(col: str, scope: str | None) -> Column:
    """Filter for rows of the scope.

    Written as a plain range on the column so Iceberg can skip whole partitions
    and files. A filter like date_format(col) = 'yyyy-MM' cannot be pushed down
    and reads the whole table.
    """
    if scope is None:
        return F.lit(True)
    start, end = month_bounds(scope)
    return (F.col(col) >= F.lit(start)) & (F.col(col) < F.lit(end))


def arrival_window(month: str) -> tuple[str, str, set[str]]:
    """Arrival folders that can hold events of `month`.

    Returns the first and last day for the daily platform folders, and the set
    of monthly legacy folders.
    """
    start, end = month_bounds(month)
    last = (end + dt.timedelta(days=C.ARRIVAL_LATENESS_DAYS)).date()
    legacy = {start.strftime("%Y-%m"), (end - dt.timedelta(days=1)).strftime("%Y-%m"),
              last.strftime("%Y-%m")}
    return start.date().isoformat(), last.isoformat(), legacy


def files_in_arrival_window(files: list, scope: str | None) -> list:
    """Keep only the raw event files a one-month run needs to read."""
    if scope is None:
        return files
    first, last, legacy_months = arrival_window(scope)
    keep = []
    for f in files:
        if len(f.partition) == C.DAILY_FOLDER_LEN:   # platform: one folder per day
            if first <= f.partition <= last:
                keep.append(f)
        elif f.partition in legacy_months:  # legacy: one folder per month
            keep.append(f)
    return keep
