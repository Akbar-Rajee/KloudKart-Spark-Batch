"""One report of the Iceberg operations the brief assesses, read from the tables.

    python kk.py iceberg-evidence

Read-only and takes no lock. For each operation it shows the table's own
metadata and checks the figures add up, so the report is evidence, not a claim:

1. Tables       format, partition spec in force, specs still present in the
                data files, files, size, snapshots, tags.
2. History      the last snapshots of curated.order_lines and whether each one
                is in main's ancestry (a snapshot that is not was never
                visible to Adwoa: a staging write that was not published).
3. Schema       the columns M002 added and how rows read them; every applied
   evolution    correction carries its reason and no other line does.
4. Partition    hourly_activity's spec change (M006): files per spec, totals.
   evolution
5. Corrections  order_lines at the tags before and after Finance's merge,
   and time     read by time travel; the change in net revenue must equal the
   travel       sum of the applied discount changes, and the list's awkward
                rows are counted by outcome.
6. Disk         live data against what is on disk (snapshots kept for time
                travel and rollback, and anything orphaned), the input for
                `python kk.py maintain`.

Every check that fails is listed at the end and the job exits 1.
Output: evidence/iceberg/<env>/iceberg_operations.md and .json
"""

from __future__ import annotations

import datetime as dt
import json

from pyspark.sql import functions as F

from kloudkart.files import write_json_atomic, write_text_atomic

from .. import config as C
from ..migrations import partition_fields
from ..session import build_session
from ..tables import PUBLISHED_TABLES

M002_COLUMNS = ("correction_reason", "correction_raised_on", "corrected_in_run")  # added by migration M002


def _md(headers: list[str], rows: list[list]) -> str:
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    for r in rows:
        out.append("| " + " | ".join("" if v is None else f"{v:,}" if isinstance(v, int)
                                     and not isinstance(v, bool) else str(v) for v in r) + " |")
    return "\n".join(out)


def _disk(spark, t: str) -> tuple[int, int]:
    loc = spark.sql(f"DESCRIBE TABLE EXTENDED {t}").filter("col_name = 'Location'").first()[1]
    path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(loc)
    cs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).getContentSummary(path)
    return cs.getFileCount(), cs.getLength()


def _tables_section(spark, s, report: dict, md: list[str]) -> list[list]:
    """Section 1: format, specs, files and snapshots per table; returns the disk rows."""
    # 1 -------------------------------------------------------------- tables
    rows, disk_rows, tables = [], [], {}
    for name in PUBLISHED_TABLES:
        t = s.table(name)
        if not spark.catalog.tableExists(t):
            continue
        f = spark.table(f"{t}.files").agg(
            F.count(F.lit(1)).alias("files"),
            F.coalesce(F.sum("file_size_in_bytes"), F.lit(0)).alias("bytes"),
            F.sort_array(F.collect_set("spec_id")).alias("specs")).first()
        refs = spark.table(f"{t}.refs")
        tags = [r[0] for r in refs.filter("type = 'TAG'").select("name").collect()]
        snaps = spark.table(f"{t}.snapshots").count()
        props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {t}").collect()}
        on_disk_files, on_disk_bytes = _disk(spark, t)
        tables[name] = {"spec": partition_fields(spark, t), "file_specs": list(f["specs"]),
                        "data_files": f["files"], "bytes": f["bytes"], "snapshots": snaps,
                        "tags": tags, "format_version": props.get("format-version"),
                        "files_on_disk": on_disk_files, "bytes_on_disk": on_disk_bytes}
        rows.append([t, props.get("format-version"), ", ".join(tables[name]["spec"]) or "none",
                     ", ".join(map(str, f["specs"])), f["files"], f"{f['bytes'] / 1e6:,.1f}",
                     snaps, len(tags)])
        disk_rows.append([t, f["files"], f"{f['bytes'] / 1e6:,.1f}", on_disk_files,
                          f"{on_disk_bytes / 1e6:,.1f}",
                          f"{on_disk_bytes / max(f['bytes'], 1):.1f}x"])
    report["tables"] = tables
    md += ["## 1. Tables", "", _md(["table", "format", "partition spec in force",
                                    "spec ids in data files", "data files", "MB",
                                    "snapshots", "tags"], rows), ""]
    return disk_rows


def _history_section(spark, s, report: dict, md: list[str]) -> None:
    """Section 2: recent order_lines snapshots and whether main saw them."""
    # 2 ------------------------------------------------------------- history
    ol = s.table("order_lines")
    # Ancestry is walked from main's head over parent ids. "Visible" means main
    # pointed at the snapshot itself at some time (the table's snapshot log):
    # with write-audit-publish a run's intermediate snapshots become ancestors
    # of main when it is fast-forwarded, but no reader of main ever saw them.
    parents = {r[0]: r[1] for r in spark.sql(
        f"SELECT snapshot_id, parent_id FROM {ol}.snapshots").collect()}
    head = spark.sql(f"SELECT snapshot_id FROM {ol}.refs WHERE name = 'main'").first()[0]
    ancestors, cur = set(), head
    while cur is not None and cur not in ancestors:
        ancestors.add(cur)
        cur = parents.get(cur)
    shown = {r[0] for r in spark.table(f"{ol}.history").select("snapshot_id").collect()}
    hist = spark.sql(f"""
        SELECT committed_at, snapshot_id, operation,
               summary['added-data-files'] AS added_files,
               summary['deleted-data-files'] AS deleted_files,
               summary['total-records'] AS total_records,
               summary['kk.run_id'] AS run_id
        FROM {ol}.snapshots ORDER BY committed_at DESC LIMIT 15""").collect()
    hist = [{**r.asDict(), "ancestor_of_main": r["snapshot_id"] in ancestors,
             "visible_on_main": r["snapshot_id"] in shown} for r in hist]
    report["order_lines_history"] = hist
    md += ["## 2. Snapshot history of curated.order_lines (latest 15)", "",
           "`ancestor of main`: part of the published lineage. `visible on main`: main pointed at "
           "this snapshot itself, so a reader could have seen it. A run writes several snapshots "
           "on the staging branch (lines, then the corrections merge) and publishes only the last "
           "one; the earlier ones become ancestors but were never visible. A snapshot that is "
           "neither belongs to a run that was not published (failed, killed, or a check that "
           "only verifies).", "",
           _md(["committed_at", "snapshot", "operation", "added files", "deleted files",
                "total records", "run", "ancestor of main", "visible on main"],
               [[str(r["committed_at"])[:19], str(r["snapshot_id"]), r["operation"],
                 r["added_files"], r["deleted_files"], r["total_records"], r["run_id"],
                 r["ancestor_of_main"], r["visible_on_main"]] for r in hist]), ""]


def _schema_section(spark, s, report: dict, md: list[str], failures: list[str]):
    """Section 3: the M002 columns and the correction reasons they carry."""
    ol = s.table("order_lines")
    # 3 ---------------------------------------------------- schema evolution
    cols = {f.name: f for f in spark.table(ol).schema.fields}
    added = [c for c in M002_COLUMNS
             if c in cols]
    schemas = spark.sql(f"SELECT count(DISTINCT latest_schema_id) FROM {ol}.metadata_log_entries") \
                   .first()[0]
    fc = spark.table(s.table("finance_corrections"))
    applied = fc.filter("outcome = 'applied'").select("order_id", "line_no", "reason")
    n_applied = applied.count()
    lines = spark.table(ol)
    with_reason = lines.filter("correction_reason IS NOT NULL")
    n_reason = with_reason.count()
    mism = (applied.join(with_reason.select("order_id", "line_no", "correction_reason"),
                         ["order_id", "line_no"], "full")
            .filter("reason IS NULL OR correction_reason IS NULL "
                    "OR reason <> correction_reason").count())
    report["schema_evolution"] = {"columns_added_by_M002": added,
                                  "schema_versions_in_metadata_log": schemas,
                                  "applied_corrections": n_applied,
                                  "lines_with_reason": n_reason,
                                  "lines_where_reason_and_list_disagree": mism}
    if len(added) != len(M002_COLUMNS):
        failures.append(f"order_lines lacks M002 columns: has {added}")
    if mism:
        failures.append(f"{mism} lines where the correction reason and Finance's list disagree")
    by_reason = with_reason.groupBy("correction_reason").count().orderBy(F.desc("count")).collect()
    md += ["## 3. Schema evolution (M002: every corrected line records why)", "",
           f"Columns added to the existing table with `ALTER TABLE ... ADD COLUMNS`: "
           f"{', '.join('`' + c + '`' for c in added)}. Adding a column is a metadata commit: "
           "no data file is rewritten, and rows written before it read NULL. The schema "
           f"versions recorded in this table's metadata log: {schemas}.", "",
           f"* Corrections Finance's list applied: {n_applied:,}",
           f"* Order lines carrying a correction reason: {n_reason:,}",
           f"* Lines where the reason and the list disagree (either side missing or "
           f"different): **{mism}**", "",
           _md(["correction_reason", "lines"], [[r[0], r[1]] for r in by_reason]), ""]
    return fc, n_applied


def _partition_section(spark, s, report: dict, md: list[str], failures: list[str]) -> None:
    """Section 4: hourly_activity's spec change and its files per spec."""
    # 4 -------------------------------------------------- partition evolution
    ha = s.table("hourly_activity")
    per_spec = spark.sql(f"""SELECT spec_id, count(*) AS files, sum(record_count) AS records,
                             sum(file_size_in_bytes) AS bytes FROM {ha}.files
                             GROUP BY spec_id ORDER BY spec_id""").collect()
    specs_meta = spark.sql(f"""SELECT count(DISTINCT spec_id) FROM {ha}.files""").first()[0]
    try:
        jt = spark.sparkContext._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, ha)
        spec_text = {int(k): " ".join(str(jt.specs().get(k)).split())
                     for k in jt.specs().keySet().toArray()}
    except Exception as exc:           # evidence only: say so rather than fail
        spec_text = {"unavailable": str(exc)[:120]}
    mig = spark.table(s.table("schema_migrations")).filter("id = 'M006'") \
               .select("applied_at", "run_id", "details").collect()
    report["partition_evolution"] = {"spec_in_force": partition_fields(spark, ha),
                                     "files_by_spec": [r.asDict() for r in per_spec],
                                     "specs": spec_text,
                                     "m006": [r.asDict() for r in mig]}
    if partition_fields(spark, ha) != ["months(hour_start)"]:
        failures.append("hourly_activity is not partitioned by months(hour_start): M006 pending")
    md += ["## 4. Partition evolution (M006: hourly_activity by month, was by year)", "",
           f"Spec in force: `{', '.join(partition_fields(spark, ha))}`. Data files by the spec "
           f"they were written with ({specs_meta} spec(s) present in the data files). Specs "
           f"the table has had: {spec_text}. Old files are never rewritten by the change; they "
           "move to the new spec only when a later write replaces them.", "",
           _md(["spec_id", "files", "records", "bytes"],
               [[r["spec_id"], r["files"], r["records"], r["bytes"]] for r in per_spec]), ""]
    if mig:
        d = json.loads(mig[0]["details"])
        md += [f"Applied {str(mig[0]['applied_at'])[:19]} by `{mig[0]['run_id']}`: main snapshot "
               f"{d.get('main_snapshot_before')} before and {d.get('main_snapshot_after')} after "
               f"(no new snapshot); files per spec before {d.get('files_by_spec_before')}, after "
               f"{d.get('files_by_spec_after')}; rows, net GHS, views before "
               f"{d.get('rows_net_views_before')}, after {d.get('rows_net_views_after')}.", ""]


def _corrections_section(spark, s, report: dict, md: list[str], failures: list[str],
                         fc, n_applied: int) -> None:
    """Section 5: Finance's corrections checked across the tags by time travel."""
    ol = s.table("order_lines")
    # 5 ------------------------------------------ corrections and time travel
    def at(tag: str):
        return spark.sql(f"""SELECT count(*) AS lines, sum(discount_ghs) AS discount,
                             sum(net_ghs) AS net FROM {ol} VERSION AS OF '{tag}'""").first()
    tag_names = {r[0] for r in spark.table(f"{ol}.refs").filter("type = 'TAG'")
                 .select("name").collect()}
    if {"corrections-before", "corrections-after"} <= tag_names:
        b, a = at("corrections-before"), at("corrections-after")
        outcomes = fc.groupBy("outcome").count().orderBy(F.desc("count")).collect()
        # Line by line across the two versions. The tags mark the last merge,
        # which after a one-month reprocess covers that month only, so the
        # checks are about the lines, not about the whole list.
        diff = spark.sql(f"""
            SELECT x.order_id, x.line_no, y.discount_ghs AS d_before, x.discount_ghs AS d_after,
                   y.net_ghs AS n_before, x.net_ghs AS n_after, x.correction_reason
            FROM {ol} VERSION AS OF 'corrections-after' x
            JOIN {ol} VERSION AS OF 'corrections-before' y USING (order_id, line_no)
            WHERE x.discount_ghs <> y.discount_ghs OR x.net_ghs <> y.net_ghs""")
        lst = fc.filter("outcome = 'applied'").select(
            "order_id", "line_no", "correct_discount_ghs", "reason")
        chk = diff.join(lst, ["order_id", "line_no"], "left").agg(
            F.count(F.lit(1)).alias("changed"),
            F.sum(F.col("correct_discount_ghs").isNull().cast("int")).alias("not_on_list"),
            F.sum((F.col("d_after") != F.col("correct_discount_ghs")).cast("int")).alias("wrong_amount"),
            F.sum((F.coalesce(F.col("correction_reason"), F.lit("")) != F.col("reason"))
                  .cast("int")).alias("wrong_reason"),
            F.sum((F.col("n_after") - F.col("n_before")
                   + F.col("d_after") - F.col("d_before") != 0).cast("int")).alias("net_not_gross_minus_discount"),
            F.sum(F.col("d_after") - F.col("d_before")).alias("discount_change")).first()
        # Every applied correction holds in the current table, whatever month it is in.
        not_held = lst.join(spark.table(ol).select("order_id", "line_no", "discount_ghs"),
                            ["order_id", "line_no"], "left") \
                      .filter("discount_ghs IS NULL OR discount_ghs <> correct_discount_ghs").count()
        changed = chk["changed"]
        report["corrections_time_travel"] = {
            "before": b.asDict(), "after": a.asDict(),
            "discount_change": a["discount"] - b["discount"],
            "net_change": a["net"] - b["net"], "line_checks": chk.asDict(),
            "applied_corrections_not_held_in_current_table": not_held,
            "list_outcomes": {r[0]: r[1] for r in outcomes}}
        if a["lines"] != b["lines"]:
            failures.append(f"the corrections merge changed the line count: {b['lines']} -> {a['lines']}")
        for k in ("not_on_list", "wrong_amount", "wrong_reason", "net_not_gross_minus_discount"):
            if chk[k]:
                failures.append(f"corrections merge: {chk[k]} changed lines {k.replace('_', ' ')}")
        if (chk["discount_change"] or 0) != a["discount"] - b["discount"]:
            failures.append("line-level discount changes do not add up to the table's change")
        if not_held:
            failures.append(f"{not_held} applied corrections do not hold in the current table")
        md += ["## 5. Finance corrections, before and after, by time travel", "",
               "Both sides are read from the same table with `VERSION AS OF '<tag>'`; the tags "
               "are kept (expiry never removes a tagged snapshot).", "",
               _md(["version", "lines", "discount GHS", "net GHS"],
                   [["corrections-before", b["lines"], f"{b['discount']:,}", f"{b['net']:,}"],
                    ["corrections-after", a["lines"], f"{a['discount']:,}", f"{a['net']:,}"],
                    ["change", a["lines"] - b["lines"], f"{a['discount'] - b['discount']:,}",
                     f"{a['net'] - b['net']:,}"]]), "",
               f"* Lines whose figures changed between the tags: {changed:,}. Of those, not on "
               f"Finance's list: {chk['not_on_list']}; discount not the listed amount: "
               f"{chk['wrong_amount']}; reason missing or different: {chk['wrong_reason']}; "
               f"net not moved by exactly the discount change: "
               f"{chk['net_not_gross_minus_discount']}.",
               f"* Their discount changes add up to {chk['discount_change'] or 0:,} GHS, the "
               f"table's change at the tags. Applied corrections ({n_applied:,}) that do not hold "
               f"in the current table: {not_held}. (An applied correction can confirm the "
               "discount already on the line, so fewer lines change than are applied.)",
               "* What happened to every row of the list (the awkward rows are everything "
               "but `applied`):", "",
               _md(["outcome", "rows"], [[r[0], r[1]] for r in outcomes]), ""]
    else:
        failures.append(f"order_lines lacks the correction tags: has {sorted(tag_names)}")


def evidence(args) -> int:
    s = C.load_settings()
    spark = build_session("kk-iceberg-evidence", "default")
    report: dict = {"env": s.env, "generated_at": dt.datetime.now(dt.UTC).isoformat()}
    failures: list[str] = []
    md: list[str] = [f"# Iceberg operations, environment `{s.env}`",
                     "", f"Generated by `python kk.py iceberg-evidence` at "
                     f"{report['generated_at'][:19]} UTC from the tables' own metadata.", ""]

    disk_rows = _tables_section(spark, s, report, md)
    _history_section(spark, s, report, md)
    fc, n_applied = _schema_section(spark, s, report, md, failures)
    _partition_section(spark, s, report, md, failures)
    _corrections_section(spark, s, report, md, failures, fc, n_applied)

    # 6 -------------------------------------------------------------- disk
    md += ["## 6. Live data against what is on disk", "",
           "What `python kk.py maintain` works on: snapshots kept for time travel and rollback "
           "(the last 10, anything younger than 7 days, every tag), metadata, and files no "
           "snapshot points to.", "",
           _md(["table", "live files", "live MB", "files on disk", "MB on disk", "disk / live"],
               disk_rows), ""]

    report["failures"] = failures
    md += ["## Checks", "", "All checks passed." if not failures else
           "\n".join(f"* FAILED: {f}" for f in failures), ""]
    out = s.evidence_dir / "iceberg" / s.env
    out.mkdir(parents=True, exist_ok=True)
    write_json_atomic(out / "iceberg_operations.json", report)
    write_text_atomic(out / "iceberg_operations.md", "\n".join(md))
    print("\n".join(md))
    return 1 if failures else 0


def register(sub, common, month_arg) -> None:
    sub.add_parser("iceberg-evidence", parents=[common],
                   help="Iceberg operations report (writes evidence/iceberg)") \
       .set_defaults(func=evidence)
