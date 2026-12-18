"""Partition evolution shown side by side, on a throw-away copy of hourly_activity.

    python kk.py partition-evolution      about 2 min, needs < 1 GB free, cleans up after itself

Migration M006 changed `marts.hourly_activity` from yearly to monthly
partitions. The snapshots in which old (yearly) and new (monthly) files lived
side by side have since been expired by maintenance, so the production table
can no longer show that state. This job replays it on a copy, step by step:

    1. copy      the published table into lake.bench.hourly_evolution,
                 partitioned by years(hour_start), as before M006
    2. evolve    REPLACE PARTITION FIELD years -> months, exactly as M006
    3. month     replace one month the way the pipeline's month run does
                 (delete the month, append it again)
    4. compact   rewrite every data file (what `python kk.py maintain` does)

After each step it records the files per partition spec, the snapshot, the
totals (they must equal the published table's), and the files and bytes a
query for one month must open, which is where the two layouts differ.

Production is only read. The copy and its files are dropped at the end.
Results: evidence/iceberg/prod/partition_evolution.json and .md
"""

from __future__ import annotations

import datetime as dt

from kloudkart import config as C
from kloudkart.files import write_json_atomic, write_text_atomic
from kloudkart.session import build_session

NS = "lake.bench"
TABLE = f"{NS}.hourly_evolution"
REPLACED_MONTH = "2025-11"        # the month the month-run evidence uses
OTHER_MONTH = "2024-11"           # same month a year earlier: its yearly file is never touched
EPOCH_YEAR = 1970                 # Iceberg's year and month transforms count from 1970


def _month_bounds(month: str) -> tuple[str, str]:
    first = dt.date.fromisoformat(f"{month}-01")
    nxt = dt.date(first.year + (first.month == 12), first.month % 12 + 1, 1)  # noqa: PLR2004 (December)
    return first.isoformat(), nxt.isoformat()


def _totals(spark, source: str, where: str = "true") -> dict:
    r = spark.sql(f"""SELECT count(*) AS n, CAST(sum(views) AS BIGINT) AS views,
                             CAST(sum(net_ghs) AS DECIMAL(20,2)) AS net_ghs
                      FROM {source} WHERE {where}""").first()
    return {"rows": r["n"], "views": r["views"], "net_ghs": str(r["net_ghs"])}


def _files_for_month(spark, month: str) -> dict:
    """Files (and bytes) a query for one month must open, from the partition values.

    A file written under the yearly spec holds a whole year, so a one-month
    query must open it; a file under the monthly spec only if it is that month.
    """
    first = dt.date.fromisoformat(f"{month}-01")
    year_value = first.year - EPOCH_YEAR
    month_value = year_value * 12 + first.month - 1
    # The files table only has a partition field for a spec that data was written with.
    fields = spark.table(f"{TABLE}.files").schema["partition"].dataType.fieldNames()
    match = {"hour_start_year": f"(spec_id = 0 AND partition.hour_start_year = {year_value})",
             "hour_start_month": f"(spec_id = 1 AND partition.hour_start_month = {month_value})"}
    where = " OR ".join(match[f] for f in fields if f in match) or "false"
    r = spark.sql(f"""SELECT count(*) AS files, coalesce(sum(file_size_in_bytes), 0) AS bytes
                      FROM {TABLE}.files WHERE {where}""").first()
    return {"files": r["files"], "bytes": int(r["bytes"])}


def _state(spark, step: str, published: str) -> dict:
    snap = spark.sql(f"SELECT snapshot_id, operation FROM {TABLE}.snapshots "
                     "ORDER BY committed_at DESC LIMIT 1").first()
    specs = [r.asDict() for r in spark.sql(f"""
        SELECT spec_id, count(*) AS files, sum(record_count) AS records,
               sum(file_size_in_bytes) AS bytes
        FROM {TABLE}.files GROUP BY spec_id ORDER BY spec_id""").collect()]
    spec_in_force = [r["col_name"] for r in spark.sql(f"DESCRIBE TABLE {TABLE}").collect()
                     if (r["col_name"] or "").startswith("Part ")]
    copy_totals = _totals(spark, TABLE)
    lo, hi = _month_bounds(REPLACED_MONTH)
    month_where = f"hour_start >= TIMESTAMP '{lo}' AND hour_start < TIMESTAMP '{hi}'"
    state = {
        "step": step,
        "snapshot_id": snap["snapshot_id"], "operation": snap["operation"],
        "partition_in_force": [r["data_type"] for r in spark.sql(f"DESCRIBE TABLE {TABLE}").collect()
                               if (r["col_name"] or "") in spec_in_force],
        "files_by_spec": specs,
        "totals": copy_totals,
        "totals_equal_published": copy_totals == _totals(spark, published),
        "month_totals_equal_published": _totals(spark, TABLE, month_where)
                                        == _totals(spark, published, month_where),
        "one_month_query_opens": {m: _files_for_month(spark, m)
                                  for m in (REPLACED_MONTH, OTHER_MONTH)},
    }
    print(f"{step}: specs {[(x['spec_id'], x['files']) for x in specs]}, "
          f"equal={state['totals_equal_published']}", flush=True)
    return state


def _write_properties(spark, published: str) -> str:
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {published}").collect()}
    keep = {k: v for k, v in props.items() if k == "format-version" or k.startswith("write.")}
    return ", ".join(f"'{k}'='{v}'" for k, v in sorted(keep.items()))


def demonstrate(spark, published: str) -> list[dict]:
    steps = []
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"""CREATE TABLE {TABLE} USING iceberg PARTITIONED BY (years(hour_start))
                  TBLPROPERTIES ({_write_properties(spark, published)})
                  AS SELECT * FROM {published} WHERE false""")
    spark.table(published).writeTo(TABLE).append()
    steps.append(_state(spark, "1 copy (yearly, as before M006)", published))

    spark.sql(f"ALTER TABLE {TABLE} REPLACE PARTITION FIELD years(hour_start) WITH months(hour_start)")
    steps.append(_state(spark, "2 evolve (REPLACE PARTITION FIELD, as M006)", published))

    lo, hi = _month_bounds(REPLACED_MONTH)
    where = f"hour_start >= TIMESTAMP '{lo}' AND hour_start < TIMESTAMP '{hi}'"
    spark.sql(f"DELETE FROM {TABLE} WHERE {where}")
    spark.table(published).where(where).writeTo(TABLE).append()
    steps.append(_state(spark, f"3 month run ({REPLACED_MONTH} replaced)", published))

    spark.sql(f"CALL lake.system.rewrite_data_files(table => '{TABLE}', "
              "options => map('rewrite-all', 'true'))")
    steps.append(_state(spark, "4 compaction (rewrite all files)", published))
    return steps


def _report_md(report: dict) -> str:
    lines = ["# Partition evolution, side by side (M006 replayed on a copy)", "",
             f"Generated by `python kk.py partition-evolution` at {report['generated_at']} UTC. "
             f"Source: `{report['published']}` (read only). Copy: `{TABLE}`, dropped afterwards.", "",
             "| step | snapshot operation | spec in force | files by spec (spec: files, rows) | "
             f"totals = published | {REPLACED_MONTH} query opens | {OTHER_MONTH} query opens |",
             "|---|---|---|---|---|---|---|"]
    for st in report["steps"]:
        specs = "; ".join(f"{x['spec_id']}: {x['files']}, {x['records']:,}" for x in st["files_by_spec"])
        q = st["one_month_query_opens"]
        lines.append(
            f"| {st['step']} | {st['operation']} | {', '.join(st['partition_in_force'])} | {specs} | "
            f"{'yes' if st['totals_equal_published'] and st['month_totals_equal_published'] else 'NO'} | "
            f"{q[REPLACED_MONTH]['files']} files, {q[REPLACED_MONTH]['bytes'] / 1e6:.2f} MB | "
            f"{q[OTHER_MONTH]['files']} files, {q[OTHER_MONTH]['bytes'] / 1e6:.2f} MB |")
    s1, s2, s3, s4 = report["steps"]
    new_files = next((x for x in s3["files_by_spec"] if x["spec_id"] == 1), {"files": 0, "records": 0})
    old_files = next((x for x in s3["files_by_spec"] if x["spec_id"] == 0), {"files": 0, "records": 0})
    q_old = s3["one_month_query_opens"][OTHER_MONTH]
    q_new = s4["one_month_query_opens"][OTHER_MONTH]
    lines += ["", "What it shows:", "",
              f"* The spec change is metadata only: same snapshot ({s1['snapshot_id']} before and "
              f"{s2['snapshot_id']} after), same files, same totals.",
              f"* The first month run after it does more than its month. Deleting {REPLACED_MONTH} "
              f"from the yearly file rewrote that year: {new_files['files']} files under the new "
              f"monthly spec ({new_files['records']:,} rows), while the {old_files['files']} untouched "
              f"yearly files ({old_files['records']:,} rows) stay under the old spec. Old and new "
              "layouts live side by side, and queries over both give the published totals.",
              f"* Until the old files are rewritten, a query for {OTHER_MONTH} still opens a whole "
              f"year: {q_old['bytes'] / 1e6:.2f} MB, against {q_new['bytes'] / 1e6:.2f} MB after "
              "compaction. Maintenance (`python kk.py maintain`, rewrite_data_files) is what moves "
              "the old files to the new spec.",
              "* Production made the spec change on 15 December (M006). Later rebuilds and "
              "maintenance have rewritten every file since, so `marts.hourly_activity` now holds "
              "only monthly files (spec 1), and the snapshots of the mixed state have expired.",
              "", f"Checks: {'all passed' if report['ok'] else 'FAILED: ' + '; '.join(report['failures'])}", ""]
    return "\n".join(lines)


def run(args) -> int:
    s = C.load_settings()
    spark = build_session("partition-evolution", args.profile,
                          dict(kv.split("=", 1) for kv in (args.conf or [])))
    published = s.table("hourly_activity")
    try:
        steps = demonstrate(spark, published)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
        if not spark.sql(f"SHOW TABLES IN {NS}").collect():
            spark.sql(f"DROP NAMESPACE IF EXISTS {NS}")
    failures = [f"{st['step']}: totals differ from the published table" for st in steps
                if not (st["totals_equal_published"] and st["month_totals_equal_published"])]
    spec_ids = [[x["spec_id"] for x in st["files_by_spec"]] for st in steps]
    expected = [[0], [0], [0, 1], [1]]
    if spec_ids != expected:
        failures.append(f"files by spec were {spec_ids}, expected {expected}")
    if steps[1]["snapshot_id"] != steps[0]["snapshot_id"]:
        failures.append("the spec change made a new snapshot (expected metadata only)")
    report = {"generated_at": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%S"),
              "published": published, "copy": TABLE, "replaced_month": REPLACED_MONTH,
              "steps": steps, "failures": failures, "ok": not failures}
    out = s.evidence_dir / "iceberg" / s.env
    out.mkdir(parents=True, exist_ok=True)
    write_json_atomic(out / "partition_evolution.json", report)
    write_text_atomic(out / "partition_evolution.md", _report_md(report))
    print(_report_md(report), flush=True)
    return 0 if report["ok"] else 1


def register(sub, common, month_arg) -> None:
    sub.add_parser("partition-evolution", parents=[common],
                   help="M006 replayed on a copy: old and new specs side by side") \
       .set_defaults(func=run)
