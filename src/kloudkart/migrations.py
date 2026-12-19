"""Migrations: how changed requirements reach tables that already exist,
without rebuilding two years of history.

Each migration runs once, in order, and is logged in audit.schema_migrations
with the snapshots it made. Running again does nothing. A new environment gets
the v1 tables from tables.py and then every migration below, so it ends up in
the same state as the long-lived one.

M001  Adwoa: "most questions now look at the last 90 days, by day and by
      category" (2026-12, after the first build).
      * New mart marts.daily_category_activity: one row per day and category
        (about 16 k rows for two years). It is the table her questions need
        and every run rebuilds it for the months in scope.
      * Rejected: changing events/order_lines from monthly to daily
        partitions. Measured on six months of events (evidence/layout/,
        docs/runtime_report.md): the 90-day query reads the same ~16 M rows
        either way and took 1.83 s daily against 1.53 s monthly, with 17x the
        files and a 75 % slower full scan. Iceberg also writes every later
        rebuild with the current spec, so "daily only for recent data" would
        not have stayed true.

M002  Finance: "every corrected line must say why it was corrected".
      * order_lines gets correction_reason, correction_raised_on and
        corrected_in_run (ALTER TABLE ADD COLUMNS changes metadata only;
        existing rows read them as NULL).
      * Lines already corrected are back-filled from
        curated.finance_corrections by a MERGE that rewrites only the data
        files holding those lines (one month), published through staging.
      * From then on the corrections merge fills the three columns itself.

M003  Performance fixes found in the stage timings of a full rebuild and in
      the layout tests (ADR-002, ADR-004). Metadata only.
      * Write distribution hash by partition instead of range. `WRITE ORDERED
        BY` in the v1 DDL had quietly set write.distribution-mode=range. A
        range shuffle samples its whole input first: two extra scans of 108 M
        raw rows (about 290 s).
      * events: no sort inside files. Measured: 43 % more write time for no
        row-group pruning (row groups span about 10 days either way) and 7 %
        on the 90-day query. order_lines keeps its local sort (small, cheap).

M004  Fill marts.daily_category_activity (M001) for all of history from the
      hourly mart that already exists. A day is the sum of its 24 hours, so
      two years fill in seconds without reading the events. Published through
      staging like any other write.

M005  The improvement beyond the brief (docs/improvement.md): every promotion
      gets a 95 % range for its retail lift and a trust grade (firm,
      provisional, weak, not_measurable) with the reasons written out. A
      figure that will still move, or that rests on two comparable days, is
      then never read as settled. Four columns are added and the 74-row table
      is recomputed from hourly_activity and published.

M006  Partition evolution: marts.hourly_activity by month instead of year.
      `REPLACE PARTITION FIELD` is one metadata commit; the existing files
      keep the yearly spec and stay readable, new writes use the monthly one,
      no data file is rewritten and no snapshot is added. The migration
      checks that itself (file counts per spec and table totals before and
      after) and fails loudly otherwise. Why: a one-month reprocess then
      rewrites one month's file of this mart instead of its year's.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import STAGING_BRANCH, Settings
from .marts import daily_category_activity, promo_performance



class MigrationsPending(RuntimeError):
    """A job that must not change the schema found migrations still to apply."""


@dataclass(frozen=True)
class Migration:
    id: str
    description: str
    apply: Callable[[SparkSession, Settings, str], dict]


def _ensure_log(spark: SparkSession, s: Settings) -> str:
    t = s.table("schema_migrations")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {t} (
        id STRING NOT NULL, description STRING, applied_at TIMESTAMP NOT NULL,
        run_id STRING, details STRING) USING iceberg
        COMMENT 'Migrations applied to this environment, in order.'""")
    return t


def _publish(spark: SparkSession, table: str) -> int:
    spark.sql(f"CALL lake.system.fast_forward('{table}', 'main', '{STAGING_BRANCH}')")
    return spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]


# --------------------------------------------------------------------- M001
def m001_daily_category_activity(spark: SparkSession, s: Settings, run_id: str) -> dict:
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {s.table('daily_category_activity')} (
          activity_date     DATE   NOT NULL,
          category          STRING NOT NULL COMMENT 'A catalogue category, or ALL (whole site)',
          views BIGINT NOT NULL, searches BIGINT NOT NULL, cart_adds BIGINT NOT NULL,
          wishlists BIGINT NOT NULL, purchase_events BIGINT NOT NULL,
          orders BIGINT NOT NULL, bulk_orders BIGINT NOT NULL, units BIGINT NOT NULL,
          gross_ghs DECIMAL(38,2) NOT NULL, discount_ghs DECIMAL(38,2) NOT NULL,
          net_ghs DECIMAL(38,2) NOT NULL COMMENT 'Revenue net of discount (delivered + pending)',
          retail_net_ghs DECIMAL(38,2) NOT NULL COMMENT 'net_ghs without bulk buyers',
          returned_net_ghs DECIMAL(38,2) NOT NULL, pending_net_ghs DECIMAL(38,2) NOT NULL,
          had_promotion BOOLEAN NOT NULL COMMENT 'A promotion covering this category ran this day',
          ingest_run_id STRING NOT NULL)
        USING iceberg PARTITIONED BY (years(activity_date))
        TBLPROPERTIES ('format-version' = '2', 'write.wap.enabled' = 'true',
                       'write.parquet.compression-codec' = 'zstd')
        COMMENT 'One row per day and category: the table for "last 90 days by day and category".'""")
    t = s.table("daily_category_activity")
    if spark.sql(f"SELECT count(*) FROM {t}.snapshots").first()[0] == 0:
        spark.table(t).limit(0).writeTo(t).append()
    return {"created": t, "filled_by": "the next build (marts phase)"}


# --------------------------------------------------------------------- M002
def m002_correction_reason(spark: SparkSession, s: Settings, run_id: str) -> dict:
    t = s.table("order_lines")
    cols = {f.name for f in spark.table(t).schema.fields}
    if "correction_reason" not in cols:
        spark.sql(f"""ALTER TABLE {t} ADD COLUMNS (
            correction_reason    STRING COMMENT 'Why Finance corrected this line (NULL = never corrected)',
            correction_raised_on DATE   COMMENT 'Date on Finance''s correction list',
            corrected_in_run     STRING COMMENT 'Pipeline run that applied the correction')""")
    fc = s.table("finance_corrections")
    applied = spark.table(fc).filter("outcome = 'applied'")
    n = applied.count()
    if n == 0:
        return {"backfilled_lines": 0}
    spark.sql(f"ALTER TABLE {t} CREATE OR REPLACE BRANCH {STAGING_BRANCH}")
    # MERGE needs a plain source. In Spark 4 a view over another Iceberg
    # table has no physical plan inside MERGE, so the small list is collected.
    src = applied.select("order_id", "line_no", "reason", "raised_on",
                         "correct_discount_ghs", "ingest_run_id")
    spark.createDataFrame(src.collect(), src.schema).createOrReplaceTempView("kk_m002")
    spark.sql(f"""
        MERGE INTO {t}.branch_{STAGING_BRANCH} l
        USING kk_m002 c ON l.order_id = c.order_id AND l.line_no = c.line_no
        WHEN MATCHED AND l.discount_ghs = c.correct_discount_ghs THEN UPDATE SET
          l.correction_reason = c.reason,
          l.correction_raised_on = c.raised_on,
          l.corrected_in_run = c.ingest_run_id""")
    snap = _publish(spark, t)
    summary = spark.sql(f"SELECT summary FROM {t}.snapshots WHERE snapshot_id = {snap}") \
                   .first()[0]
    return {"backfilled_lines": n, "snapshot": snap,
            "data_files_rewritten": summary.get("deleted-data-files"),
            "data_files_added": summary.get("added-data-files"),
            "total_data_files": summary.get("total-data-files")}


# --------------------------------------------------------------------- M003
def m003_hash_distribution(spark: SparkSession, s: Settings, run_id: str) -> dict:
    ev, ol = s.table("events"), s.table("order_lines")
    spark.sql(f"ALTER TABLE {ev} WRITE UNORDERED")
    spark.sql(f"ALTER TABLE {ev} SET TBLPROPERTIES ('write.distribution-mode' = 'hash')")
    spark.sql(f"ALTER TABLE {ol} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY order_date, category")
    out = {}
    for t in (ev, ol):
        props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {t}").collect()}
        out[t] = {"distribution": props.get("write.distribution-mode"),
                  "sort_order": props.get("sort-order", "none")}
    return out


# --------------------------------------------------------------------- M004
def m004_fill_daily_from_hourly(spark: SparkSession, s: Settings, run_id: str) -> dict:
    t = s.table("daily_category_activity")
    daily = daily_category_activity(spark.table(s.table("hourly_activity")),
                                    spark.table(s.table("promotions")), None, run_id)
    spark.sql(f"ALTER TABLE {t} CREATE OR REPLACE BRANCH {STAGING_BRANCH}")
    daily.writeTo(f"{t}.branch_{STAGING_BRANCH}") \
         .option("snapshot-property.kk.run_id", run_id).overwrite(F.lit(True))
    snap = _publish(spark, t)
    return {"rows": spark.table(t).count(), "snapshot": snap}


# --------------------------------------------------------------------- M005
def m005_promotion_confidence(spark: SparkSession, s: Settings, run_id: str) -> dict:
    """Add the lift range and trust grade to promo_performance and fill them.

    Every build recomputes this 74-row table from hourly_activity, so the fill
    is the same code the marts phase runs, written to staging and published.
    The curated tables are not touched."""
    t = s.table("promo_performance")
    cols = {f.name for f in spark.table(t).schema.fields}
    if "confidence" not in cols:
        spark.sql(f"""ALTER TABLE {t} ADD COLUMNS (
            retail_net_lift_low  DOUBLE COMMENT 'Low end of the 95 % range of retail_net_lift (baseline-day spread)',
            retail_net_lift_high DOUBLE COMMENT 'High end of that range; NULL when the baseline could be zero',
            confidence           STRING COMMENT 'firm | provisional | weak | not_measurable',
            confidence_reasons   ARRAY<STRING> COMMENT 'Every caveat that applies, in plain words')""")
    perf, _ = promo_performance(spark, spark.table(s.table("promotions")),
                                spark.table(s.table("hourly_activity")), run_id)
    spark.sql(f"ALTER TABLE {t} CREATE OR REPLACE BRANCH {STAGING_BRANCH}")
    perf.writeTo(f"{t}.branch_{STAGING_BRANCH}") \
        .option("snapshot-property.kk.run_id", run_id).overwrite(F.lit(True))
    snap = _publish(spark, t)
    grades = {r[0]: r[1] for r in spark.table(t).groupBy("confidence").count().collect()}
    return {"snapshot": snap, "grades": grades}


# --------------------------------------------------------------------- M006
def partition_fields(spark: SparkSession, table: str) -> list[str]:
    """The table's current partition transforms, e.g. ['months(hour_start)']."""
    rows = spark.sql(f"DESCRIBE TABLE {table}").collect()
    out, inside = [], False
    for r in rows:
        name = (r["col_name"] or "").strip()
        if name == "# Partitioning":
            inside = True
            continue
        if inside:
            if not name.startswith("Part "):
                break
            out.append((r["data_type"] or "").strip())
    return out


def _files_by_spec(spark: SparkSession, table: str) -> dict:
    return {str(r[0]): {"data_files": r[1], "bytes": r[2]} for r in spark.sql(
        f"SELECT spec_id, count(*), sum(file_size_in_bytes) FROM {table}.files "
        f"GROUP BY spec_id ORDER BY spec_id").collect()}


def m006_hourly_monthly_partitions(spark: SparkSession, s: Settings, run_id: str) -> dict:
    """hourly_activity: partition by month instead of year, without a rewrite.

    A one-month reprocess replaces one month of this mart. With yearly files
    that DELETE rewrites the whole year (twelve months) to drop one; with
    monthly files it rewrites one month's file. Promotion windows and the
    last-90-days question also prune to a few month files instead of a year.

    Iceberg keeps every partition spec a table ever had. Existing files stay
    in the old (yearly) spec and are still read and pruned correctly; only
    files written from now on use the monthly spec. Nothing is rewritten, no
    snapshot is added: the change is one metadata commit. The next full
    rebuild lays everything out by month.
    """
    t = s.table("hourly_activity")
    before = partition_fields(spark, t)
    if before == ["months(hour_start)"]:
        return {"skipped": "already partitioned by months(hour_start)"}
    def snap() -> int:
        return spark.sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'main'").first()[0]

    def totals() -> list[str]:
        return [str(v) for v in spark.table(t).agg(
            F.count(F.lit(1)), F.sum("net_ghs"), F.sum("views")).first()]

    snap_before, files_before, totals_before = snap(), _files_by_spec(spark, t), totals()
    spark.sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD years(hour_start) WITH months(hour_start)")
    out = {"table": t, "spec_before": before, "spec_after": partition_fields(spark, t),
           "main_snapshot_before": snap_before, "main_snapshot_after": snap(),
           "files_by_spec_before": files_before, "files_by_spec_after": _files_by_spec(spark, t),
           "rows_net_views_before": totals_before, "rows_net_views_after": totals()}
    if out["files_by_spec_before"] != out["files_by_spec_after"] \
            or out["rows_net_views_before"] != out["rows_net_views_after"] \
            or out["spec_after"] != ["months(hour_start)"]:
        raise RuntimeError(f"M006: partition change was not metadata-only: {out}")
    return out


MIGRATIONS = [
    Migration("M001", "Adwoa: daily_category_activity mart (last 90 days by day and category)",
              m001_daily_category_activity),
    Migration("M002", "Finance: every corrected line records why", m002_correction_reason),
    Migration("M003", "Write distribution hash-by-partition (was range); no sort for events",
              m003_hash_distribution),
    Migration("M004", "Fill daily_category_activity for all history from hourly_activity",
              m004_fill_daily_from_hourly),
    Migration("M005", "promo_performance: 95 % lift range and a trust grade with reasons",
              m005_promotion_confidence),
    Migration("M006", "hourly_activity partitioned by month (was year), no rewrite of history",
              m006_hourly_monthly_partitions),
]


def applied(spark: SparkSession, s: Settings) -> set[str]:
    t = _ensure_log(spark, s)
    return {r[0] for r in spark.table(t).select("id").collect()}


def pending(spark: SparkSession, s: Settings) -> list[Migration]:
    done = applied(spark, s)
    return [m for m in MIGRATIONS if m.id not in done]


def apply_pending(spark: SparkSession, s: Settings, run_id: str) -> list[dict]:
    t = _ensure_log(spark, s)
    results = []
    for m in pending(spark, s):
        print(f"  applying {m.id}: {m.description}", flush=True)
        details = m.apply(spark, s, run_id)
        spark.createDataFrame(
            [(m.id, m.description, dt.datetime.now(dt.UTC).replace(tzinfo=None),
              run_id, json.dumps(details, default=str))],
            "id string, description string, applied_at timestamp, run_id string, details string"
        ).writeTo(t).append()
        results.append({"id": m.id, **details})
        print(f"  {m.id} done: {details}", flush=True)
    return results
