"""The on-call questions: did the last run finish, and what is published?

    python kk.py status                     runs, killed runs, main vs staging per table
    python kk.py status --reconciliation    plus the row reconciliation per month

Read-only and takes no lock, so it is safe while another job is running.
"""

from __future__ import annotations

from pyspark.sql import functions as F

from .. import config as C
from ..session import build_session
from ..tables import PUBLISHED_TABLES


def status(args) -> int:
    s = C.load_settings()
    spark = build_session("kk-status", "default")
    if not spark.catalog.tableExists(s.table("runs")):
        print("No pipeline tables yet. Run `python kk.py rebuild`.")
        return 0

    runs = spark.table(s.table("runs"))
    ends = runs.filter("status NOT IN ('running', 'publishing', 'published')").select(
        "ingest_run_id", F.col("status").alias("end_status"), "finished_at", "seconds",
        F.col("message").alias("end_message"))
    # A run that wrote "publishing" and then nothing was stopped part way through
    # publishing: some tables may be on it and others not (runbook section 2).
    publishing = runs.filter("status = 'publishing'").select(
        "ingest_run_id", F.lit(True).alias("publish_started"))
    # "published": main moved on every table; the data is live even if the
    # job stopped afterwards (e.g. while creating the audit tags).
    moved = runs.filter("status = 'published'").select(
        "ingest_run_id", F.lit(True).alias("main_moved"))
    summary = (runs.filter("status = 'running'")
               .select("ingest_run_id", "job", "started_at", "args")
               .join(ends, "ingest_run_id", "left")
               .join(publishing, "ingest_run_id", "left")
               .join(moved, "ingest_run_id", "left")
               .withColumn("outcome", F.coalesce(
                   "end_status",
                   F.when(F.col("main_moved"),
                          F.lit("NO END RECORD, BUT PUBLISHED: main moved, then the job stopped")),
                   F.when(F.col("publish_started"),
                          F.lit("NO END RECORD, STOPPED WHILE PUBLISHING: re-run or roll back")),
                   F.lit("NO END RECORD: killed or still running")))
               .orderBy(F.desc("started_at")))
    print("\n== Last runs (a run with no end record was killed, or is running now)")
    summary.select("started_at", "job", "ingest_run_id", "outcome", "seconds",
                   F.substring("end_message", 1, 120).alias("message")) \
           .show(args.runs, truncate=False)

    print("== Published (main) and staging, per table")
    rows = []
    for name in PUBLISHED_TABLES:
        t = s.table(name)
        if not spark.catalog.tableExists(t):
            continue        # migration pending (`python kk.py migrate`)
        refs = {r["name"]: r["snapshot_id"] for r in spark.table(f"{t}.refs").collect()}
        main, staged = refs.get("main"), refs.get(C.STAGING_BRANCH)
        snap = (spark.table(f"{t}.snapshots").filter(F.col("snapshot_id") == main)
                .select("committed_at", "operation").first())
        state = ("in sync" if main == staged else
                 "STAGING AHEAD: unpublished writes (failed or running job)"
                 if staged else "no staging branch")
        rows.append((name, main, snap["committed_at"] if snap else None,
                     snap["operation"] if snap else None, state))
    spark.createDataFrame(rows, "table string, main_snapshot bigint, committed_at timestamp, "
                                "operation string, staging string").show(truncate=False)

    print("== Audit tags on order_lines (time travel: VERSION AS OF '<tag>')")
    spark.table(f"{s.table('order_lines')}.refs").filter("type = 'TAG'") \
         .select("name", "snapshot_id", "max_reference_age_in_ms").show(truncate=False)

    # Only builds check and reconcile data; maintenance, migrations and
    # rollbacks do not, so "the last successful run" means the last build.
    last_ok = (runs.filter("status = 'succeeded' AND job IN ('rebuild', 'reprocess_month')")
               .orderBy(F.desc("finished_at")).first())
    if last_ok:
        rid = last_ok["ingest_run_id"]
        print(f"== Data quality results of the last successful build {rid}")
        spark.table(s.table("dq_results")).filter(F.col("ingest_run_id") == rid) \
             .select("check_name", "severity", "passed", "observed", "threshold") \
             .show(50, truncate=False)
        rec = spark.table(s.table("reconciliation")).filter(F.col("ingest_run_id") == rid)
        print(f"== Reconciliation totals of {rid} (unexplained must be 0)")
        rec.groupBy("source").pivot("stage").agg(F.sum("rows")).show(truncate=False)
        if args.reconciliation:
            rec.groupBy("source", "period_month").pivot("stage").agg(F.sum("rows")) \
               .orderBy("source", "period_month").show(200, truncate=False)
    return 0


def register(sub, common, month_arg) -> None:
    p = sub.add_parser("status", help="last runs, published state, checks")
    p.add_argument("--reconciliation", action="store_true")
    p.add_argument("--runs", type=int, default=10)
    p.set_defaults(func=status)
