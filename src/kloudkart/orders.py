"""Order lines: raw order exports to curated.order_lines, then Finance's corrections.

Built-in Spark functions only, unit-tested in tests/test_orders.py. Each rule
names the data finding behind it (F-xx in docs/data_findings.md).
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from . import config as C
from . import quality, sources
from .events import file_attributes, read_raw
from .runs import RunContext, staging
from .scope import in_scope, month_bounds
from .sources import SourceFile

ORDER_STATUSES = ("delivered", "cancelled", "returned", "pending")
CHANNELS = ("web", "app", "whatsapp")


def read_orders(spark: SparkSession, files: list[SourceFile]) -> DataFrame:
    """Every raw order line in one shape, with the gateway clock fault removed."""
    attrs = file_attributes(spark, files)
    parts = []
    for contract, raw in read_raw(spark, files, attrs):
        if contract.version == "legacy":
            customer = F.col("customer_id").cast("bigint")
            customer_ok = F.col("customer_id").isNotNull()
        else:
            # Platform exports write the same numeric id as text: C + 7 digits (F-05).
            digits = F.regexp_extract(F.col("customer_id"), r"^C(\d{7})$", 1)
            customer = F.when(digits != "", digits.cast("bigint"))
            customer_ok = digits != ""
        recorded = F.col("order_ts").cast("timestamp")
        # Gateway clock fault (F-03): app orders in the affected period are one
        # hour late. The test uses the corrected local day, so both edges are exact.
        skewed = ((F.col("channel") == C.GATEWAY_SKEW_CHANNEL)
                  & F.to_date(recorded - F.expr(f"INTERVAL {C.GATEWAY_SKEW_SECONDS} SECONDS"))
                  .between(F.lit(C.GATEWAY_SKEW_FROM), F.lit(C.GATEWAY_SKEW_UNTIL)))
        shift = F.when(skewed, F.lit(-C.GATEWAY_SKEW_SECONDS)).otherwise(F.lit(0))
        parts.append(raw.select(
            "order_id", "line_no",
            (recorded + F.make_dt_interval(secs=shift)).alias("order_ts"),
            recorded.alias("order_ts_recorded"),
            shift.cast("int").alias("ts_correction_seconds"),
            customer.alias("customer_id"),
            customer_ok.alias("_customer_ok"),
            "product_id", "quantity", "unit_price_ghs", "discount_ghs", "promo_code",
            "channel", "city", "status",
            F.col("exported_at").cast("timestamp").alias("exported_at"),
            F.lit(contract.version).alias("source_system"),
            "arrival_partition", "source_file",
        ))
    if not parts:
        raise quality.DataQualityFailure("no order exports for this scope: nothing to process")
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def resolve_skew_boundary(orders: DataFrame, purchases: DataFrame) -> DataFrame:
    """Settle the one hour the clock rule cannot (F-03).

    An app order recorded between 00:00 and 01:00 on the day after the fault
    ended is either a late-evening order from the last faulty day (recorded an
    hour late) or a just-after-midnight order from the first good day (recorded
    correctly). The export alone cannot tell them apart. The order's own
    purchase events can: they come 5 to 60 seconds before the real order time.
    Only these few orders (35 in the full history) are looked up.
    """
    lo = dt.datetime.combine(C.GATEWAY_SKEW_UNTIL + dt.timedelta(days=1), dt.time())
    hi = lo + dt.timedelta(seconds=C.GATEWAY_SKEW_SECONDS)
    ambiguous = ((F.col("channel") == C.GATEWAY_SKEW_CHANNEL)
                 & (F.col("order_ts_recorded") >= F.lit(lo))
                 & (F.col("order_ts_recorded") < F.lit(hi)))
    last_buy = (purchases
                .filter((F.col("event_ts") >= F.lit(lo - dt.timedelta(hours=2)))
                        & (F.col("event_ts") < F.lit(hi)))
                .groupBy("order_id").agg(F.max("event_ts").alias("_last_buy")))
    j = orders.join(F.broadcast(last_buy), "order_id", "left")
    recorded_ok = ambiguous & (F.unix_timestamp("order_ts_recorded")
                               - F.unix_timestamp("_last_buy")).between(0, 120)
    return (j.withColumn("order_ts", F.when(recorded_ok, F.col("order_ts_recorded"))
                         .otherwise(F.col("order_ts")))
             .withColumn("ts_correction_seconds", F.when(recorded_ok, F.lit(0))
                         .otherwise(F.col("ts_correction_seconds")))
             .drop("_last_buy"))


def add_reject_reason(df: DataFrame, products: DataFrame) -> DataFrame:
    """Adds `category` from the catalogue and `reject_reason` (NULL = keep)."""
    cat = F.broadcast(products.select("product_id", F.col("category").alias("_cat"),
                                      F.lit(True).alias("_known")))
    j = df.join(cat, "product_id", "left")
    gross = F.col("quantity") * F.col("unit_price_ghs")
    reason = (
        F.when(F.col("arrival_partition").isNull(), "unknown_source_file")
        .when(F.col("order_id").isNull() | F.col("line_no").isNull(), "missing_key")
        .when(F.col("order_ts_recorded").isNull(), "missing_order_ts")
        .when(~F.col("_customer_ok"), "bad_customer_id")
        .when(F.col("_known").isNull(), "unknown_product")
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "non_positive_quantity")
        .when(F.col("unit_price_ghs").isNull() | (F.col("unit_price_ghs") < 0), "bad_unit_price")
        .when(F.col("discount_ghs").isNull() | (F.col("discount_ghs") < 0), "bad_discount")
        .when(F.col("discount_ghs") > gross, "discount_exceeds_gross")
        .when(~F.col("status").isin(*ORDER_STATUSES), "unknown_status")
        .when(~F.col("channel").isin(*CHANNELS), "unknown_channel")
        .when(F.col("order_ts") < F.lit(C.EARLIEST_PLAUSIBLE).cast("timestamp"), "before_history")
        .when(F.col("order_ts") > F.col("exported_at"), "order_after_its_export")
    )
    return (j.withColumn("category", F.col("_cat"))
             .withColumn("reject_reason", reason)
             .drop("_cat", "_known", "_customer_ok"))


SUPERSEDED_REASON = "superseded_by_later_export"


def rank_copies(df: DataFrame) -> DataFrame:
    """Number the copies of each (order_id, line_no), latest export first.

    Adds export_copies, _rn (1 = the copy that is kept) and kept_source_file
    (the export the kept copy came from).
    """
    w = Window.partitionBy("order_id", "line_no")
    # The last key makes the order total: two copies of a line in ONE export file
    # would otherwise tie, and split_copies evaluates the ranking twice (kept and
    # superseded), so Spark could pick a different winner each time. A hash of the
    # whole row orders different rows the same way in every evaluation; rows equal
    # in every column give the same result whichever wins.
    row_hash = F.xxhash64(*[F.col(c) for c in df.columns])
    latest_first = w.orderBy(F.col("exported_at").desc(), F.col("source_file").desc(), row_hash.desc())
    whole = latest_first.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    return (df
            .withColumn("export_copies", F.count(F.lit(1)).over(w).cast("int"))
            .withColumn("_rn", F.row_number().over(latest_first))
            .withColumn("kept_source_file", F.first("source_file").over(whole)))


def split_copies(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """One row per (order_id, line_no), and the copies that lost (F-08).

    kept: the latest export wins. November 2025 was exported twice; the second
    export has final statuses for lines the first still showed as pending.
    Keeping both would count Black Friday 2025 twice.

    superseded: nothing is thrown away. Each older copy goes to the quarantine
    with the reason `superseded_by_later_export` and the export that replaced
    it. The reconciliation checks that their number equals the duplicates
    removed. Every input row is in exactly one of the two.
    """
    ranked = rank_copies(df)
    kept = ranked.filter(F.col("_rn") == 1).drop("_rn", "kept_source_file")
    superseded = (ranked.filter(F.col("_rn") > 1).drop("_rn")
                  .withColumn("reject_reason", F.lit(SUPERSEDED_REASON)))
    return kept, superseded


def finalise(df: DataFrame, run_id: str) -> DataFrame:
    """The curated column order (tables.py plus the columns migration M002 added)."""
    gross = (F.col("quantity") * F.col("unit_price_ghs")).cast("decimal(14,2)")
    return df.select(
        "order_id", "line_no", "order_ts", F.to_date("order_ts").alias("order_date"),
        "order_ts_recorded", "ts_correction_seconds", "customer_id", "product_id",
        "category", "quantity", "unit_price_ghs",
        gross.alias("gross_ghs"),
        F.col("discount_ghs"),
        F.col("discount_ghs").alias("discount_ghs_exported"),
        (gross - F.col("discount_ghs")).cast("decimal(14,2)").alias("net_ghs"),
        "promo_code", "channel", "city", "status",
        (F.col("status") != "pending").alias("status_is_final"),
        "exported_at", "export_copies", "source_system", "source_file",
        F.lit(run_id).alias("ingest_run_id"),
        # Filled by the corrections MERGE for the lines it corrects (M002).
        F.lit(None).cast("string").alias("correction_reason"),
        F.lit(None).cast("date").alias("correction_raised_on"),
        F.lit(None).cast("string").alias("corrected_in_run"),
    )


def files_for_month(files: list[SourceFile], scope: str) -> list[SourceFile]:
    """The order exports that can hold a line of the month `scope`.

    A line belongs to the month of its corrected order time, which is its
    recorded time or one hour earlier (F-03). So a line of the month has a
    recorded time in [month start, month end + 1 hour], and a file whose
    footer range lies wholly outside that window cannot hold one. Kept
    whatever its range: a file without statistics, and a file with lines that
    have no order time (those are filed under their arrival month).
    The rows-read check then compares against exactly the files read, and the
    month's reconciliation is unchanged, because it only counts the month.
    """
    start, end = month_bounds(scope)
    window_end = end + dt.timedelta(seconds=C.GATEWAY_SKEW_SECONDS)

    def can_hold(f: SourceFile) -> bool:
        if f.ts_nulls is None or f.ts_nulls > 0:
            return True
        if f.ts_min is None:            # no timestamps at all: nothing to place
            return False
        return f.ts_min <= window_end and f.ts_max >= start

    return [f for f in files if can_hold(f)]


def build(spark: SparkSession, ctx: RunContext, files: list[SourceFile],
          products: DataFrame, scope: str | None) -> None:
    """Raw order exports to curated order lines, for the scope, on staging.

    A full rebuild reads every export. A month reads every export whose footer
    says it can hold a line of that month (files_for_month), so a re-export of
    the month is always seen, wherever it was filed. Rows are then scoped by
    their corrected order month.
    """
    s = ctx.s
    if scope is not None:
        files = files_for_month(files, scope)
        ctx.facts["order_files_read"] = len(files)
    raw = read_orders(spark, files)
    # Events are already on staging, so the boundary hour of the clock fix can
    # be settled from each order's own purchase events.
    purchases = (spark.table(staging(s.table("events")))
                 .filter("event_type = 'purchase'").select("order_id", "event_ts"))
    raw = resolve_skew_boundary(raw, purchases)
    checked = add_reject_reason(raw, products).withColumn("period_month", F.coalesce(
        F.date_format("order_ts", "yyyy-MM"), F.substring("arrival_partition", 1, 7))).cache()
    # Released even when a check below stops the run.
    try:
        rows_in_scope = checked.filter(F.lit(True) if scope is None else F.col("period_month") == scope)
        valid = rows_in_scope.filter("reject_reason IS NULL")

        # Every row read is accounted for before anything is written (as for events).
        # The counts also fill the cache, so the write below reads no file again.
        counts = [r.asDict() for r in checked.groupBy("period_month", "reject_reason").count().collect()]
        unmatched = sum(r["count"] for r in counts if r["reject_reason"] == "unknown_source_file")
        if unmatched:
            raise quality.DataQualityFailure(
                f"orders: {unmatched:,} rows could not be matched to the checked file list "
                "(did the file URI format change?). Nothing was written.")
        ctx.facts["order_raw_rows_read"] = quality.check_rows_read("orders", counts, files)

        # Not persisted on purpose: keeping the ranked rows on local disk so the
        # write and the quarantine share one window shuffle was measured on
        # 2026-12-18 and saved nothing (order_lines phase 118.5 s vs 117.8 s on a
        # rebuild, slower on a month), so each recomputes it from `checked`.
        kept, superseded = split_copies(valid)
        ctx.stage(finalise(kept, ctx.run_id), s.table("order_lines")).overwrite(
            in_scope("order_ts", scope))
        # Rejected rows and superseded copies: nothing leaves without a record.
        to_quarantine = rows_in_scope.filter("reject_reason IS NOT NULL").unionByName(
            superseded, allowMissingColumns=True)
        quality.write_quarantine(ctx, "orders", to_quarantine, scope, has_rows=True)
        quality.record_raw_counts(ctx, "orders", counts, scope)
    finally:
        checked.unpersist()


# ======================================================== Finance corrections
def classify_corrections(raw: DataFrame, lines: DataFrame) -> DataFrame:
    """Give every row of Finance's list exactly one outcome (F-09).

    invalid                 order id, line or amount cannot be read, or the
                            amount is negative or larger than the line itself
    duplicate_in_file       the same row appears earlier in the file
    conflicting_amounts     the same line is listed with different amounts;
                            nothing is applied until Finance says which is right
    no_matching_order_line  the line is not in any export
    applied                 merged into order_lines
    """
    p = raw.select(
        F.trim("order_id").alias("order_id"),
        F.expr("try_cast(trim(line_no) AS INT)").alias("line_no"),
        F.expr("try_cast(trim(correct_discount_ghs) AS DECIMAL(12,2))").alias("correct_discount_ghs"),
        F.trim("reason").alias("reason"),
        F.expr("try_to_date(trim(raised_on), 'yyyy-MM-dd')").alias("raised_on"),
        "file_row",
    )
    unreadable = (F.col("order_id").isNull() | F.col("line_no").isNull()
                  | F.col("correct_discount_ghs").isNull() | F.col("raised_on").isNull())
    same_row = Window.partitionBy("order_id", "line_no", "correct_discount_ghs",
                                  "reason", "raised_on").orderBy("file_row")
    p = p.withColumn("_dup", F.row_number().over(same_row) > 1)
    same_line = Window.partitionBy("order_id", "line_no")
    p = p.withColumn("_amounts", F.size(F.collect_set(
        F.when(~F.col("_dup"), F.col("correct_discount_ghs"))).over(same_line)))
    # Only the lines the list names (hundreds, of millions in the table): a broadcast
    # semi-join, so the left join below never shuffles the whole table.
    keys = F.broadcast(p.select("order_id", "line_no").dropna().distinct())
    named = lines.join(keys, ["order_id", "line_no"], "left_semi")
    j = p.join(named, ["order_id", "line_no"], "left")
    outcome = (
        F.when(unreadable, "invalid")
        .when(F.col("_dup"), "duplicate_in_file")
        .when(F.col("_amounts") > 1, "conflicting_amounts")
        .when(F.col("gross_ghs").isNull(), "no_matching_order_line")
        .when((F.col("correct_discount_ghs") < 0)
              | (F.col("correct_discount_ghs") > F.col("gross_ghs")), "invalid")
        .otherwise("applied"))
    return j.withColumn("outcome", outcome).drop("_dup", "_amounts")


def order_ts_range(rows: DataFrame) -> str:
    """` AND t.order_ts BETWEEN <first> AND <last>` over the rows' order_ts, or ''.

    Formatted by Spark in the session time zone and read back by the SQL
    parser in the same zone, to the microsecond, so no row can fall outside.
    """
    fmt = "yyyy-MM-dd HH:mm:ss.SSSSSS"
    lo, hi = rows.agg(F.date_format(F.min("order_ts"), fmt),
                      F.date_format(F.max("order_ts"), fmt)).first()
    if lo is None:
        return ""
    return f" AND t.order_ts BETWEEN TIMESTAMP '{lo}' AND TIMESTAMP '{hi}'"


def apply_corrections(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:
    """Merge Finance's correction list into order_lines on staging.

    Every row of the list gets an outcome; only "applied" rows change data. The
    table is tagged just before and just after the merge, so an auditor can
    query both figures (ADR-003).
    """
    s = ctx.s
    sources.check_csv_header(s.corrections_file, sources.CORRECTIONS_CSV.fieldNames())
    lines_table = staging(s.table("order_lines"))
    raw = (spark.read.schema(sources.CORRECTIONS_CSV).option("header", True)
           .option("mode", "FAILFAST").csv(str(s.corrections_file))
           .coalesce(1)   # one small file in one partition, so ids follow file order
           .withColumn("file_row", (F.monotonically_increasing_id() + 2).cast("int")))
    lines = spark.table(lines_table).select(
        "order_id", "line_no", "order_ts", "gross_ghs",
        F.col("discount_ghs_exported").alias("discount_before"))
    classified = classify_corrections(raw, lines).cache()
    try:
        ctx.stage(classified.select(
            "order_id", "line_no", "correct_discount_ghs", "reason", "raised_on", "file_row",
            "outcome", "discount_before", F.lit(ctx.run_id).alias("ingest_run_id"),
        ), s.table("finance_corrections")).overwrite(F.lit(True))
        ctx.facts["correction_outcomes"] = {
            r["outcome"]: r["count"] for r in classified.groupBy("outcome").count().collect()}

        to_apply = classified.filter("outcome = 'applied'").filter(in_scope("order_ts", scope))
        n = to_apply.count()
        ctx.facts["corrections_applied_in_scope"] = n
        if n == 0:
            return
        before = ctx.staged_snapshot(s.table("order_lines"))
        # MERGE needs a fixed source, and the classification read the very table we
        # merge into, so the (small) list is collected first.
        cols = ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"]
        # The run id travels as a column, so no value is written into the SQL text.
        small = to_apply.select(*cols, F.lit(ctx.run_id).alias("run_id"))
        spark.createDataFrame(small.collect(), small.schema).createOrReplaceTempView("kk_corrections")
        # The order-time range of the lines to correct, on the target side of
        # ON, lets Iceberg skip every month (partition) and file outside it:
        # a month run reads one month, not the whole table. Exact, because each
        # line's order_ts came from this same staged snapshot.
        spark.sql(f"""
            MERGE INTO {lines_table} t
            USING kk_corrections c
            ON t.order_id = c.order_id AND t.line_no = c.line_no{order_ts_range(to_apply)}
            WHEN MATCHED THEN UPDATE SET
              t.discount_ghs = c.correct_discount_ghs,
              t.net_ghs = CAST(t.gross_ghs - c.correct_discount_ghs AS DECIMAL(14,2)),
              t.correction_reason = c.reason,
              t.correction_raised_on = c.raised_on,
              t.corrected_in_run = c.run_id
        """)
        after = ctx.staged_snapshot(s.table("order_lines"))
        # The dated tags are audit evidence and must not move: a month run names
        # its own with the month, so it never replaces a full rebuild's tag (or
        # another month's) for the same raised-on day. corrections-before/after
        # are the moving "latest run" tags (ADR-003).
        suffix = "" if scope is None else f"-{scope}"
        for day in sorted({str(r["raised_on"]) for r in small.select("raised_on").distinct().collect()}):
            ctx.tag(s.table("order_lines"), f"finance-{day}{suffix}-before", before)
            ctx.tag(s.table("order_lines"), f"finance-{day}{suffix}-after", after)
        ctx.tag(s.table("order_lines"), "corrections-before", before)
        ctx.tag(s.table("order_lines"), "corrections-after", after)
        ctx.facts["corrections_snapshots"] = {"before": before, "after": after}
    finally:
        classified.unpersist()
