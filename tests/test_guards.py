"""Guards that stop a run early with the right message, or keep its records honest."""

import argparse
from types import SimpleNamespace

import pytest

from kloudkart import quality
from kloudkart.runs import DiskSpaceGuard, RunContext


def test_rates_and_shares_are_safe_on_an_empty_scope():
    # A share of good rows and a rate of bad rows: with no rows, neither fails.
    assert quality._ratio(0, 0) == 1.0
    assert quality._rate(0, 0) == 0.0
    assert quality._rate(1, 100) == 0.01


def test_month_outside_the_history_is_refused():
    from main import month_arg
    assert month_arg("2025-11") == "2025-11"
    for bad in ("2024-09", "2026-10", "2025-13", "25-11"):
        with pytest.raises(argparse.ArgumentTypeError):
            month_arg(bad)


def _bare_context():
    ctx = RunContext.__new__(RunContext)       # no Spark, no lock: only the guard logic
    ctx._disk_tripped = False
    ctx._pending_tags = []
    return ctx


def test_tripped_disk_guard_stops_the_next_step():
    ctx = _bare_context()
    ctx._raise_if_disk_tripped()               # not tripped: nothing happens
    ctx._disk_tripped = True
    with pytest.raises(DiskSpaceGuard):
        ctx._raise_if_disk_tripped()


def test_tags_wait_for_publish():
    ctx = _bare_context()
    calls = []
    ctx.spark = SimpleNamespace(sql=calls.append)
    ctx.tag("lake.curated.order_lines", "corrections-after", 42)
    assert calls == []                         # nothing tagged before publish
    assert ctx._pending_tags == [("lake.curated.order_lines", "corrections-after", 42, 3650)]
