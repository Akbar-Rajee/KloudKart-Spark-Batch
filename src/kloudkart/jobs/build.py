"""Build jobs: full rebuild, one-month reprocess, the month check, migrations.

    python kk.py rebuild                 full history, tuned profile
    python kk.py rebuild --profile default   same job with Spark's defaults
    python kk.py month 2025-11           replace one month only
    python kk.py verify-month 2026-02    reprocess a month and prove it matches
    python kk.py migrate                 apply pending migrations on their own

A rebuild is safe to run again at any time. It replaces the rows in one
published step and keeps the table history, so the previous state can still be
read by time travel. Readers see nothing until every check has passed.
"""

from __future__ import annotations

import json

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .. import migrations, pipeline
from ..files import write_json_atomic
from ..runs import DataQualityFailure, snapshot_of, start_run
from ..scope import in_scope, month_bounds


def rebuild(args) -> int:
    spark, _, ctx = start_run("rebuild", args)
    with ctx:
        pipeline.run(spark, ctx, scope=None)
    return 0


def month(args) -> int:
    """Reads only the arrival folders that can hold the month's events (the
    month plus the lateness window), replaces only that month's rows, applies
    Finance's corrections for that month again, recomputes the promotion table
    and publishes in one step."""
    spark, _, ctx = start_run("reprocess_month", args)
    with ctx:
        pipeline.run(spark, ctx, scope=args.month)
    return 0


def migrate(args) -> int:
    """Builds apply pending migrations themselves as their first step, so the
    tables always match the code. This job applies (and times) a requirement
    change on its own, without a rebuild. It holds the pipeline lock."""
    spark, s, ctx = start_run("migrate", args)
    with ctx:
        waiting = migrations.pending(spark, s)
        print(f"{len(waiting)} pending: {[m.id for m in waiting]}")
        with ctx.phase("migrations"):
            ctx.facts["migrations"] = migrations.apply_pending(spark, s, ctx.run_id)
    print(json.dumps(ctx.facts["migrations"], indent=2, default=str))
    return 0


# ------------------------------------------------------------ verify-month
# table -> time column that picks out a month (None = compare the whole table)
VERIFY_TABLES = {
    "events": "event_ts",
    "order_lines": "order_ts",
    "hourly_activity": "hour_start",
    "daily_category_activity": "activity_date",
    "promo_performance": None,
    "promo_baseline_days": None,
    "finance_corrections": None,
}


def _rows(spark, table: str, snapshot: int, col: str | None, scope: str) -> DataFrame:
    # Which run wrote or corrected a row differs on purpose. The data must not.
    df = (spark.read.option("versionAsOf", snapshot).table(table)
          .drop("ingest_run_id", "corrected_in_run"))
    return df.filter(in_scope(col, scope)) if col else df


def _other_month_files(spark, table: str, snapshot: int, col: str, scope: str) -> set[str]:
    """Data files whose time column starts outside the month."""
    start, end = month_bounds(scope)
    files = spark.sql(f"SELECT * FROM {table}.files VERSION AS OF {snapshot}")
    lo = F.col("readable_metrics")[col]["lower_bound"]
    return {r[0] for r in files.select("file_path", lo.alias("lo"))
            .filter((F.col("lo") < F.lit(start)) | (F.col("lo") >= F.lit(end))).collect()}


def verify_month(args) -> int:
    """Reprocess one month and prove it equals the full rebuild and touches nothing else.

    1. Under the lock, refuse if a migration is pending, then note the
       published snapshot of each table (normally a full rebuild's output).
    2. Run the normal one-month reprocess, up to but not including publish.
    3. Compare the month's staged rows with the published ones on every column
       except the run lineage columns, and the whole promotion tables
       (diff_counts: one pass per table).
    4. Check that every data file of every other month is the very same file
       as before: the other months were not rewritten, not just equal.
    5. Publish only if all of that holds. A difference publishes nothing.

    Writes evidence/verify/<env>/<month>.json. Exits 1 on any difference.
    """
    spark, s, ctx = start_run("reprocess_month", args)
    tables = {k: s.table(k) for k in VERIFY_TABLES}
    report = {"month": args.month, "run_id": ctx.run_id, "reference_snapshots": None,
              "tables": {}}
    ok = True
    try:
        with ctx:
            # Under the lock, so no other writer can move main between this read
            # and the comparison. A pending migration would change the tables
            # during the reprocess, so the reference would no longer be comparable.
            waiting = migrations.pending(spark, s)
            if waiting:
                raise migrations.MigrationsPending(
                    f"{len(waiting)} migration(s) pending ({', '.join(m.id for m in waiting)}): run "
                    "`python kk.py migrate` first, then verify-month. Nothing was written.")
            ref = {k: snapshot_of(spark, t) for k, t in tables.items()}
            report["reference_snapshots"] = ref
            published = pipeline.run(spark, ctx, scope=args.month, publish=False)
            new = {k: ctx.staged_snapshot(t) for k, t in tables.items()}
            report["new_snapshots"] = new
            # Steps so far: the reprocess itself, before the comparison and the
            # publish step (~2-3 s), and without Spark start-up. Not the same
            # clock as the run record's total "seconds".
            report["reprocess_seconds"] = round(sum(p["seconds"] for p in ctx.phases), 1)
            with ctx.phase("compare_with_published"):
                for k, col in VERIFY_TABLES.items():
                    entry = _compare(spark, tables[k], ref[k], new[k], col, args.month)
                    ok &= entry.pop("ok")
                    report["tables"][k] = entry
                    print(f"  {k:24s} {entry}")
            if not ok:
                raise DataQualityFailure(
                    f"month {args.month} differs from the published tables; nothing was "
                    "published (see the comparison above)")
            with ctx.phase("publish"):
                ctx.publish(published)
    finally:
        _write_verify_report(s, args.month, report, ok)
    return 0


def _compare(spark, table: str, ref: int, new: int, col: str | None, scope: str) -> dict:
    """Rows of the month in two snapshots, and (time tables) the other months' files."""
    entry = diff_counts(_rows(spark, table, ref, col, scope), _rows(spark, table, new, col, scope))
    ok = entry["rows_only_in_reference"] == 0 and entry["rows_only_in_reprocessed"] == 0
    if col and table.endswith(("events", "order_lines")):
        before = _other_month_files(spark, table, ref, col, scope)
        after = _other_month_files(spark, table, new, col, scope)
        entry["other_month_files_reference"] = len(before)
        entry["other_month_files_identical"] = before == after
        ok &= before == after
    entry["ok"] = ok
    return entry


def diff_counts(a: DataFrame, b: DataFrame) -> dict:
    """Row counts of two frames and the rows only in each, in one pass.

    Same numbers as a.count(), b.count(), a.exceptAll(b).count() and
    b.exceptAll(a).count() (duplicates counted, NULLs equal), but one
    shuffle instead of four jobs: every distinct row is grouped once, with how
    often it occurs on each side.
    """
    side = "__kk_side"
    both = (a.withColumn(side, F.lit(1))
            .unionByName(b.select(*a.columns).withColumn(side, F.lit(-1))))
    per_row = both.groupBy(*a.columns).agg(
        F.sum(F.when(F.col(side) == 1, 1).otherwise(0)).alias("na"),
        F.sum(F.when(F.col(side) == -1, 1).otherwise(0)).alias("nb"))
    r = per_row.agg(
        F.sum("na").alias("rows_reference"),
        F.sum("nb").alias("rows_reprocessed"),
        F.sum(F.greatest(F.col("na") - F.col("nb"), F.lit(0))).alias("rows_only_in_reference"),
        F.sum(F.greatest(F.col("nb") - F.col("na"), F.lit(0))).alias("rows_only_in_reprocessed"),
    ).first().asDict()
    return {k: int(v or 0) for k, v in r.items()}


def _write_verify_report(s, month: str, report: dict, ok: bool) -> None:
    complete = len(report["tables"]) == len(VERIFY_TABLES)
    report["identical_to_full_rebuild"] = ok if complete else None
    out = s.evidence_dir / "verify" / s.env
    write_json_atomic(out / f"{month}.json", report)
    verdict = ("IDENTICAL to the full rebuild, published" if ok and complete
               else "DIFFERENT, nothing published" if complete
               else "not compared (the reprocess failed), nothing published")
    print(f"\nmonth {month}: {verdict} (reprocess before publish took "
          f"{report.get('reprocess_seconds', '-')}s) -> {out / (month + '.json')}")


def register(sub, common, month_arg) -> None:
    sub.add_parser("rebuild", parents=[common], help="full rebuild from the raw exports") \
       .set_defaults(func=rebuild)
    p = sub.add_parser("month", parents=[common], help="reprocess one month (YYYY-MM)")
    p.add_argument("month", type=month_arg)
    p.set_defaults(func=month)
    p = sub.add_parser("verify-month", parents=[common],
                       help="reprocess one month and prove it matches the full rebuild")
    p.add_argument("month", type=month_arg)
    p.set_defaults(func=verify_month)
    sub.add_parser("migrate", parents=[common], help="apply pending migrations") \
       .set_defaults(func=migrate)
