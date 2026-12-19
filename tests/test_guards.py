"""Guards that stop a run early with the right message, or keep its records honest."""

import argparse
import threading
import time
from types import SimpleNamespace

import pytest

from kloudkart import quality, runs
from kloudkart.runs import DataQualityFailure, DiskSpaceGuard, PipelineLocked, RunContext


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
    ctx._watch_stop = threading.Event()
    ctx.run_id = "test-run"
    ctx.facts = {}
    ctx.published = {}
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


def test_a_failing_tag_does_not_fail_a_published_run():
    ctx = _bare_context()
    calls, logged = [], []

    def sql(stmt):
        calls.append(stmt)
        if "CREATE OR REPLACE TAG" in stmt and "bad" in stmt:
            raise RuntimeError("tag refused")

    ctx.spark = SimpleNamespace(sql=sql)
    ctx.staged_snapshot = lambda table: 7
    ctx._log_run = lambda status, message=None, published=None: logged.append(status)
    ctx.tag("lake.curated.order_lines", "bad-tag", 7)
    ctx.tag("lake.curated.order_lines", "corrections-after", 7)
    ctx.publish(["lake.curated.order_lines"])        # must not raise: main has moved
    assert logged == ["publishing", "published"]      # the move is on record before any tag
    assert ctx.published == {"lake.curated.order_lines": 7}
    assert ctx.facts["tags_created"] == ["corrections-after"]
    assert len(ctx.facts["tag_errors"]) == 1 and "bad-tag" in ctx.facts["tag_errors"][0]
    assert ctx._pending_tags == []


class _CountingSparkContext:
    def __init__(self):
        self.cancels = 0

    def cancelAllJobs(self):  # noqa: N802 - the PySpark name
        self.cancels += 1


def _watched_context(monkeypatch, free):
    ctx = _bare_context()
    ctx.spark = SimpleNamespace(sparkContext=_CountingSparkContext())
    ctx.disk_watch_interval = 0.01
    monkeypatch.setattr(runs, "free_gb", free)
    return ctx


def test_disk_guard_keeps_cancelling_after_it_trips(monkeypatch):
    ctx = _watched_context(monkeypatch, lambda: 1.0)
    ctx._start_disk_watchdog()
    time.sleep(0.3)
    ctx._watch_stop.set()
    assert ctx._disk_tripped
    assert ctx.spark.sparkContext.cancels >= 2       # a job started after the trip is cancelled too


def test_disk_guard_survives_an_error_reading_the_disk(monkeypatch):
    def broken():
        raise OSError("disk gone")

    ctx = _watched_context(monkeypatch, broken)
    ctx._start_disk_watchdog()
    time.sleep(0.1)
    assert ctx._watch_thread.is_alive()               # still watching
    ctx._watch_stop.set()
    ctx._watch_thread.join(1)
    assert "disk gone" in ctx.facts["disk_guard_error"]
    assert not ctx._disk_tripped


def test_tables_are_created_only_under_the_lock(monkeypatch):
    ctx = _bare_context()
    order = []
    ctx.take_lock = True
    ctx.min_free_to_start = 0
    ctx.spark, ctx.s, ctx.job, ctx.profile = None, SimpleNamespace(data_root="d", env="e"), "j", "p"
    monkeypatch.setattr(runs, "free_gb", lambda: 100.0)
    monkeypatch.setattr(runs, "ensure_tables", lambda spark, s: order.append("ensure_tables"))
    ctx._acquire_lock = lambda: order.append("lock")
    ctx._start_disk_watchdog = lambda: order.append("watchdog")
    ctx._log_run = lambda status, message=None, published=None: order.append(status)
    ctx.__enter__()
    assert order == ["lock", "ensure_tables", "watchdog", "running"]


def test_failing_table_setup_releases_the_lock(monkeypatch):
    ctx = _bare_context()
    ctx.take_lock, ctx.min_free_to_start, ctx.spark, ctx.s = True, 0, None, None
    released = []
    monkeypatch.setattr(runs, "free_gb", lambda: 100.0)

    def no_catalog(spark, s):
        raise RuntimeError("catalog down")

    monkeypatch.setattr(runs, "ensure_tables", no_catalog)
    ctx._acquire_lock = lambda: None
    ctx._release_lock = lambda: released.append(True)
    with pytest.raises(RuntimeError, match="catalog down"):
        ctx.__enter__()
    assert released == [True]


def test_exit_codes_say_retry_later_or_needs_a_person():
    from kloudkart.migrations import MigrationsPending
    from kloudkart.sources import SchemaContractViolation
    from main import EXIT_NEEDS_A_PERSON, EXIT_RETRY_LATER, exit_code
    assert (EXIT_RETRY_LATER, EXIT_NEEDS_A_PERSON) == (75, 65)
    assert exit_code(PipelineLocked("busy")) == 75
    assert exit_code(DiskSpaceGuard("full")) == 75
    assert exit_code(DataQualityFailure("bad rows")) == 65
    assert exit_code(SchemaContractViolation("new column")) == 65
    assert exit_code(MigrationsPending("run migrate")) == 65
    assert exit_code(RuntimeError("anything else")) == 1
    # A Spark error raised because the disk guard cancelled the jobs is a disk problem.
    cancelled = RuntimeError("Job 12 cancelled")
    cancelled.kk_exit_code = 75
    assert exit_code(cancelled) == 75
