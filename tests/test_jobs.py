"""Job-level guards: verify-month, its comparison, and the maintenance report."""

import json
from types import SimpleNamespace

import pytest

from kloudkart.jobs import build, maintenance
from kloudkart.migrations import MigrationsPending


class _Ctx:
    """Stands in for RunContext: entering it is taking the lock."""

    run_id = "verify-test"

    def __init__(self, events):
        self.events = events

    def __enter__(self):
        self.events.append("lock")
        return self

    def __exit__(self, *exc):
        return False


def test_verify_month_refuses_pending_migrations_before_reading_anything(monkeypatch):
    events, reports = [], []
    s = SimpleNamespace(table=lambda k: f"lake.x.{k}")
    monkeypatch.setattr(build, "start_run", lambda job, args: ("spark", s, _Ctx(events)))
    monkeypatch.setattr(build.migrations, "pending",
                        lambda spark, s: [SimpleNamespace(id="M007")])
    monkeypatch.setattr(build, "snapshot_of", lambda *a: events.append("read reference"))
    monkeypatch.setattr(build, "_write_verify_report",
                        lambda s, month, report, ok: reports.append(report))
    with pytest.raises(MigrationsPending, match="migrate"):
        build.verify_month(SimpleNamespace(month="2026-03"))
    assert events == ["lock"]                    # the reference was never read
    assert reports[0]["tables"] == {}            # reported as "not compared"


def test_one_pass_comparison_counts_like_except_all(spark):
    schema = "k string, v int"
    a = spark.createDataFrame([("x", 1), ("x", 1), ("y", None), ("z", 3)], schema)
    b = spark.createDataFrame([("x", 1), ("y", None), ("w", 4), ("w", 4)], schema)
    got = build.diff_counts(a, b)
    assert got == {"rows_reference": 4, "rows_reprocessed": 4,
                   "rows_only_in_reference": a.exceptAll(b).count(),
                   "rows_only_in_reprocessed": b.exceptAll(a).count()}
    assert (got["rows_only_in_reference"], got["rows_only_in_reprocessed"]) == (2, 2)
    same = build.diff_counts(a, a)
    assert (same["rows_only_in_reference"], same["rows_only_in_reprocessed"]) == (0, 0)
    empty = build.diff_counts(a.limit(0), a.limit(0))
    assert empty == dict.fromkeys(got, 0)


def _table_report(files_before, files_after):
    side = {"data_files": files_before, "snapshots": 3, "files_on_disk": 9, "bytes_on_disk": 100}
    return {"before": side, "after": {**side, "data_files": files_after},
            "remove_orphan_files": {"files_removed": 2}}


def test_maintenance_report_keeps_the_tables_done_before_a_failure(tmp_path):
    report = {"events": _table_report(10, 4),
              # this table failed half way: compaction done, no "after"
              "order_lines": {"before": _table_report(6, 6)["before"],
                              "rewrite_data_files": {"rewritten_data_files_count": 5}}}
    path = maintenance.write_report(tmp_path / "maintenance" / "prod", "maint-1", report)
    assert json.loads(path.read_text()) == report
    head = maintenance.summarise(report, path)
    assert head["tables"] == 1 and head["incomplete_tables"] == ["order_lines"]
    assert head["data_files_before"] == 10 and head["data_files_after"] == 4
    assert head["orphan_files_removed"] == 2
