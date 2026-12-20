"""Roll published tables back to a known good state.

    python kk.py rollback --to-run <run_id>                every table that run published
    python kk.py rollback --to-run <run_id> --tables order_lines promo_performance
    python kk.py rollback --tag corrections-before --tables order_lines
    python kk.py rollback --to-run <run_id> --dry-run      show the plan, change nothing

Why roll back "to a run" and not "to a snapshot": the marts are built from the
curated tables, so rolling back one table alone can leave the promotion
figures describing data that is gone. Every successful run records in
audit.runs.published_snapshots the snapshot it published for each table.
Going back to that run restores tables that passed the same reconciliation
and quality gate together.

How: Iceberg's set_current_snapshot moves `main` to the chosen snapshot. It
rewrites no data and deletes nothing, so a rollback can be undone by rolling
forward to a later run. Snapshots older than the maintenance retention (7 days
and the last 10) may already be gone. Tagged snapshots (the Finance
before/after tags) are kept for 10 years.

Holds the pipeline lock and is logged in audit.runs like any other job.
"""

from __future__ import annotations

import json

from pyspark.sql import functions as F

from ..runs import InputNotFound, snapshot_of, start_run
from ..tables import PUBLISHED_TABLES


def plan_from_run(spark, s, run_id: str) -> dict[str, int]:
    rows = (spark.table(s.table("runs"))
            # "published" is written as soon as main has moved, so a run that
            # stopped afterwards (a failed tag, a kill) can still be returned to.
            .filter((F.col("ingest_run_id") == run_id)
                    & F.col("status").isin("succeeded", "published")
                    & F.col("published_snapshots").isNotNull())
            .select("published_snapshots").collect())
    if not rows:
        raise InputNotFound(f"run {run_id} has no successful end record with published "
                            "snapshots. Pick one from `python kk.py status`.")
    published = json.loads(rows[0]["published_snapshots"])
    short_name = {s.table(n): n for n in PUBLISHED_TABLES}
    unknown = sorted(set(published) - set(short_name))
    if unknown:
        raise InputNotFound(f"run {run_id} published tables this version does not know: {unknown}")
    return {short_name[t]: int(sid) for t, sid in published.items()}


def plan_from_tag(spark, s, tag: str, tables: list[str]) -> dict[str, int]:
    plan = {}
    for n in tables:
        # n is one of PUBLISHED_TABLES (argparse choices); the tag is compared as a
        # value in a DataFrame filter, never written into SQL text
        r = (spark.table(f"{s.table(n)}.refs")
             .filter((F.col("type") == "TAG") & (F.col("name") == tag))
             .select("snapshot_id").collect())
        if not r:
            raise InputNotFound(f"{s.table(n)} has no tag {tag!r}")
        plan[n] = int(r[0]["snapshot_id"])
    return plan


def rollback(args) -> int:
    spark, s, ctx = start_run("rollback", args)
    with ctx:
        plan = (plan_from_run(spark, s, args.to_run) if args.to_run
                else plan_from_tag(spark, s, args.tag, args.tables))
        if args.tables:
            plan = {n: sid for n, sid in plan.items() if n in args.tables}
        ctx.facts["plan"] = plan
        print(f"{'table':24s} {'current main':>20s} -> {'target':>20s}")
        for n, sid in plan.items():
            t = s.table(n)
            cur = snapshot_of(spark, t)
            exists = spark.table(f"{t}.snapshots").filter(F.col("snapshot_id") == sid).count()
            note = "   (already)" if cur == sid else ""
            note += "" if exists else "   MISSING (expired by maintenance)"
            print(f"{n:24s} {cur:>20d} -> {sid:>20d}{note}")
            if not exists:
                raise InputNotFound(f"{t}: snapshot {sid} no longer exists. "
                                    "Choose a newer run or a tag.")
        if args.dry_run:
            print("dry run: nothing changed")
            return 0
        for n, sid in plan.items():
            # CALL takes no parameter markers: the table name is built from a fixed
            # list (PUBLISHED_TABLES) and the snapshot id was cast to int above.
            spark.sql(f"CALL lake.system.set_current_snapshot(table => '{s.table(n)}', "
                      f"snapshot_id => {int(sid)})")
            ctx.published[s.table(n)] = sid
        print(f"rolled back {len(plan)} tables. `python kk.py status` shows the new state.")
    return 0


def register(sub, common, month_arg) -> None:
    p = sub.add_parser("rollback", parents=[common],
                       help="move tables back to a run's or a tag's snapshots")
    target = p.add_mutually_exclusive_group(required=True)
    target.add_argument("--to-run", help="run id whose published snapshots to restore")
    target.add_argument("--tag", help="tag to restore (needs --tables)")
    p.add_argument("--tables", nargs="*", choices=PUBLISHED_TABLES, metavar="TABLE",
                   help=f"only these tables (short names: {', '.join(PUBLISHED_TABLES)})")
    p.add_argument("--dry-run", action="store_true")

    def run(args) -> int:
        if args.tag and not args.tables:
            p.error("--tag needs --tables: tags belong to one table")
        return rollback(args)
    p.set_defaults(func=run)
