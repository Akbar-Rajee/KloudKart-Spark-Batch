"""Table upkeep: compaction, manifest rewrite, snapshot expiry, orphan clean-up.

    python kk.py maintain                          every published table
    python kk.py maintain --orphan-age-hours 1     after an incident (lock held)

For each table, in this order, with the table measured before and after:

1. rewrite_data_files   pack small files up to the 128 MB target. Month
                        reprocesses and the hourly mart leave small files, and
                        readers pay for every file they open.
2. rewrite_manifests    one manifest per partition range instead of one per
                        commit, so query planning stays fast.
3. expire_snapshots     drop snapshots older than --retain-days (7), always
                        keeping the last 10 and every tagged snapshot (the
                        Finance before/after tags are kept for 10 years).
4. remove_orphan_files  delete files no snapshot points to, which is what a
                        killed write leaves behind. Default age 72 h.

The job holds the pipeline lock, so it never runs during a build.
Results go to evidence/maintenance/<env>/<run_id>.json.
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import functions as F

from kloudkart.files import write_json_atomic

from ..config import STAGING_BRANCH
from ..runs import start_run
from ..tables import PUBLISHED_TABLES

TARGET_FILE_BYTES = 128 * 1024 * 1024


def table_stats(spark, t: str) -> dict:
    f = spark.table(f"{t}.files").agg(
        F.count("*").alias("data_files"),
        F.coalesce(F.sum("file_size_in_bytes"), F.lit(0)).alias("bytes"),
        F.coalesce(F.avg("file_size_in_bytes"), F.lit(0)).alias("avg_file_bytes"),
        F.coalesce(F.sum((F.col("file_size_in_bytes") < 16 * 1024 * 1024).cast("int")),
                   F.lit(0)).alias("files_under_16mb")).first().asDict()
    f["snapshots"] = spark.table(f"{t}.snapshots").count()
    f["manifests"] = spark.table(f"{t}.manifests").count()
    # What is really on disk, including files no snapshot points to any more.
    loc = spark.sql(f"DESCRIBE TABLE EXTENDED {t}").filter("col_name = 'Location'").first()[1]
    path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(loc)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    summary = fs.getContentSummary(path)
    f["files_on_disk"] = summary.getFileCount()
    f["bytes_on_disk"] = summary.getLength()
    return {k: (round(v) if isinstance(v, float) else v) for k, v in f.items()}


def drop_published_staging(spark, table: str, runs_table: str) -> str:
    """Drop the staging branch if everything on it is already published.

    After a build, staging points at a snapshot in main's history. That ref
    alone keeps the snapshot alive, so once compaction rewrites main, expiry
    cannot free the old files. The next build creates the branch again anyway.
    A staging snapshot that is NOT in main's history belongs to a build that
    failed or was rejected. It is kept: the post-mortem needs it.
    """
    refs = {r["name"]: r["snapshot_id"]
            for r in spark.sql(f"SELECT name, snapshot_id FROM {table}.refs").collect()}
    if STAGING_BRANCH not in refs:
        return "absent"
    staged = refs[STAGING_BRANCH]
    published = spark.sql(
        f"SELECT 1 FROM {table}.history WHERE is_current_ancestor "
        f"AND snapshot_id = {staged}").count() > 0
    if not published:
        # Expiry can shorten main's history. Then use the run log: the snapshot
        # was published if the run that wrote it reached "published".
        published = spark.sql(f"""
            SELECT 1 FROM {table}.snapshots s JOIN {runs_table} r
              ON r.ingest_run_id = s.summary['kk.run_id']
            WHERE s.snapshot_id = {staged}
              AND r.status IN ('succeeded', 'published')""").count() > 0
    if not published:
        return "kept: holds unpublished snapshot"
    spark.sql(f"ALTER TABLE {table} DROP BRANCH {STAGING_BRANCH}")
    return "dropped: already published"


def remove_orphans(spark, table: str, older_than: dt.datetime) -> int:
    """Delete files under the table folder that no snapshot points to.

    The SQL procedure refuses ages under 24 h, because a write in progress
    looks exactly like an orphan. This job holds the single-writer lock, so no
    write can be in progress. After an incident the operator may pass a
    shorter age, and then the Action API is called directly. It does the same
    listing and checks, without that floor.
    """
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    if older_than <= now - dt.timedelta(hours=24):
        return spark.sql(f"""CALL lake.system.remove_orphan_files(
                table => '{table}',
                older_than => TIMESTAMP '{older_than:%Y-%m-%d %H:%M:%S}')""").count()
    jvm = spark._jvm
    jtable = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
    millis = int(older_than.replace(tzinfo=dt.UTC).timestamp() * 1000)
    result = (jvm.org.apache.iceberg.spark.actions.SparkActions.get(spark._jsparkSession)
              .deleteOrphanFiles(jtable).olderThan(millis).execute())
    it, removed = result.orphanFileLocations().iterator(), 0
    while it.hasNext():
        it.next()
        removed += 1
    return removed


def maintain_table(spark, s, ctx, name: str, args, now: dt.datetime, steps: dict) -> dict:
    """Fills `steps` as it goes, so a failure keeps the steps already done."""
    t = s.table(name)
    steps["before"] = table_stats(spark, t)
    with ctx.phase(name):
        # Before compaction, while main's history still links back to it.
        steps["staging_branch"] = drop_published_staging(spark, t, s.table("runs"))
        if not args.skip_compaction:
            steps["rewrite_data_files"] = spark.sql(f"""CALL lake.system.rewrite_data_files(
                    table => '{t}', strategy => 'binpack',
                    options => map('min-input-files', '2',
                                   'target-file-size-bytes', '{TARGET_FILE_BYTES}',
                                   'partial-progress.enabled', 'true'))""").first().asDict()
            steps["after_compaction"] = table_stats(spark, t)
            steps["rewrite_manifests"] = spark.sql(
                f"CALL lake.system.rewrite_manifests(table => '{t}')").first().asDict()
        older = now - dt.timedelta(days=args.retain_days)
        steps["expire_snapshots"] = spark.sql(f"""CALL lake.system.expire_snapshots(
                table => '{t}', older_than => TIMESTAMP '{older:%Y-%m-%d %H:%M:%S}',
                retain_last => {args.retain_last})""").first().asDict()
        orphan_before = now - dt.timedelta(hours=args.orphan_age_hours)
        steps["remove_orphan_files"] = {"files_removed": remove_orphans(spark, t, orphan_before)}
        steps["after"] = table_stats(spark, t)
    b, a = steps["before"], steps["after"]
    print(f"  {name:24s} files {b['data_files']:>6} -> {a['data_files']:>6}  "
          f"avg {b['avg_file_bytes'] / 1e6:7.1f} -> {a['avg_file_bytes'] / 1e6:7.1f} MB  "
          f"snapshots {b['snapshots']:>4} -> {a['snapshots']:>4}  "
          f"on disk {b['files_on_disk']:>6} -> {a['files_on_disk']:>6} files, "
          f"{b['bytes_on_disk'] / 1e9:6.2f} -> {a['bytes_on_disk'] / 1e9:6.2f} GB")
    return steps


def maintain(args) -> int:
    # Maintenance frees space, so it may start with little of it.
    spark, s, ctx = start_run("maintenance", args, min_free_to_start_gb=2)
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    report: dict[str, dict] = {}
    with ctx:
        try:
            for name in args.tables:
                if spark.catalog.tableExists(s.table(name)):   # absent: migration pending
                    report[name] = {}
                    maintain_table(spark, s, ctx, name, args, now, report[name])
        finally:
            # Written even when a table fails: compaction and expiry already
            # done on the others (and the failed table's finished steps) stay on
            # record. The run record keeps the headline and where the report is.
            try:
                path = write_report(s.evidence_dir / "maintenance" / s.env, ctx.run_id, report)
                ctx.facts["maintenance"] = summarise(report, path)
            except Exception as e:   # never hide the error that brought us here
                print(f"warning: could not write the maintenance report: {e}", flush=True)
    return 0


def write_report(out, run_id: str, report: dict):
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{run_id}.json"
    write_json_atomic(path, report)
    return path


def summarise(report: dict, path) -> dict:
    """Headline of a maintenance report: totals before and after, and its file.

    Totals cover the tables that finished; a table that stopped part way is
    listed under incomplete_tables (its finished steps are in the report)."""
    done = {n: t for n, t in report.items() if "after" in t}

    def tot(side: str, key: str) -> int:
        return sum(t[side][key] for t in done.values())

    p = str(path)
    return {"report": "evidence/" + p.split("/evidence/", 1)[1] if "/evidence/" in p else p,
            "tables": len(done),
            "incomplete_tables": sorted(set(report) - set(done)),
            **{f"{k}_{side}": tot(side, k) for k in ("data_files", "snapshots",
                                                      "files_on_disk", "bytes_on_disk")
               for side in ("before", "after")},
            "orphan_files_removed": sum(t["remove_orphan_files"]["files_removed"]
                                        for t in done.values())}


def register(sub, common, month_arg) -> None:
    p = sub.add_parser("maintain", parents=[common], help="compact, expire, clean up")
    p.add_argument("--retain-days", type=int, default=7)
    p.add_argument("--retain-last", type=int, default=10,
                   help="snapshots kept whatever their age (tagged ones are always kept)")
    p.add_argument("--orphan-age-hours", type=float, default=72)
    p.add_argument("--tables", nargs="*", default=list(PUBLISHED_TABLES))
    p.add_argument("--skip-compaction", action="store_true")
    p.set_defaults(func=maintain)
