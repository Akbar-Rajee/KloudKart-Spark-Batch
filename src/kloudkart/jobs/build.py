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
from ..runs import snapshot_of, start_run
from ..scope import in_scope, month_bounds
from kloudkart.files import write_json_atomic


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
        todo = migrations.pending(spark, s)
        print(f"{len(todo)} pending: {[m.id for m in todo]}")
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

    1. Note the published snapshot of each table (normally a full rebuild's output).
    2. Run the normal one-month reprocess.
    3. Compare the month's rows before and after on every column except the
       run lineage columns, and the whole promotion tables.
    4. Check that every data file of every other month is the very same file
       as before: the other months were not rewritten, not just equal.

    Writes evidence/verify/<env>/<month>.json. Exits 1 on any difference.
    """
    spark, s, ctx = start_run("reprocess_month", args)
    tables = {k: s.table(k) for k in VERIFY_TABLES}
    ref = {k: snapshot_of(spark, t) for k, t in tables.items()}

    with ctx:
        pipeline.run(spark, ctx, scope=args.month)
    seconds = round(sum(p["seconds"] for p in ctx.phases), 1)

    new = {k: snapshot_of(spark, t) for k, t in tables.items()}
    report = {"month": args.month, "run_id": ctx.run_id, "reprocess_seconds": seconds,
              "reference_snapshots": ref, "new_snapshots": new, "tables": {}}
    ok = True
    for k, col in VERIFY_TABLES.items():
        a = _rows(spark, tables[k], ref[k], col, args.month)
        b = _rows(spark, tables[k], new[k], col, args.month)
        only_ref, only_new = a.exceptAll(b).count(), b.exceptAll(a).count()
        entry = {"rows_reference": a.count(), "rows_reprocessed": b.count(),
                 "rows_only_in_reference": only_ref, "rows_only_in_reprocessed": only_new}
        if k in ("events", "order_lines"):
            before = _other_month_files(spark, tables[k], ref[k], col, args.month)
            after = _other_month_files(spark, tables[k], new[k], col, args.month)
            entry["other_month_files_reference"] = len(before)
            entry["other_month_files_identical"] = before == after
            ok &= before == after
        ok &= only_ref == 0 and only_new == 0
        report["tables"][k] = entry
        print(f"  {k:24s} {entry}")
    report["identical_to_full_rebuild"] = ok
    out = s.evidence_dir / "verify" / s.env
    out.mkdir(parents=True, exist_ok=True)
    write_json_atomic(out / f"{args.month}.json", report)
    verdict = "IDENTICAL to the full rebuild" if ok else "DIFFERENT"
    print(f"\nmonth {args.month}: {verdict} (reprocess took {seconds}s) "
          f"-> {out / (args.month + '.json')}")
    return 0 if ok else 1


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
