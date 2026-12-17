"""Row reconciliation, the quarantine, and the data quality checks.

Nana's rule: every raw row is accounted for, from the exports to the curated
tables, with a reason for every row that does not make it through. For each
source and month:

    raw_rows = curated_rows + duplicates_removed + quarantined_<reason> ...

and every removed duplicate copy is itself stored in the quarantine (reason
duplicate_event_copy or superseded_by_later_export), so nothing removed is
lost: duplicates_removed must equal duplicate_copies_in_quarantine.

raw_rows is counted from the raw files in the same run and checked against the
Parquet footers. curated_rows and duplicates_removed are read back from the
staging branch after the write. These are separate measurements, so
"unexplained" is a real check, not something that is zero by construction.
A non-zero "unexplained", or a failed error-level check, stops the run before
anything is published.
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import config as C
from .runs import DataQualityFailure, RunContext, staging
from .scope import in_scope, month_bounds
from .sources import SourceFile

# Quarantine reasons for duplicate copies that were removed from the curated
# tables but kept as evidence (events.DUPLICATE_REASON, orders.SUPERSEDED_REASON).
# They are not rule failures, so the quarantine-rate checks do not count them.
DUPLICATE_REASONS = ("duplicate_event_copy", "superseded_by_later_export")

# Quality gate thresholds, each with the value the full history gives
# (production rebuild of 15 December). A breach means the data changed, not
# noise. Severity "error" stops publishing; "warn" is logged only.
MAX_LEGACY_MONTHS_LATE = 1         # legacy month folders hold at most next month's events
MIN_VIEW_SHARE = 0.5               # observed 74.9%; a renamed event type collapses it
MIN_EVENT_PRICE_IN_BAND = 0.99     # observed 99.95% within the band below
EVENT_PRICE_BAND = (0.5, 1.0)      # shown price between 50% and 100% of the list price
MAX_QUARANTINE_RATE = 0.001        # observed 0: any new defect class shows here
MIN_ORDER_PRICE_MATCH = 0.995      # observed 100%: unit price = catalogue (FREEGIFT: 0)
MAX_PENDING_SHARE = 0.25           # observed 10.6%; pending lines count as booked revenue
MAX_UNLINKED_ORDER_SHARE = 0.01    # observed 0: orders with no purchase event
MAX_OFF_CLOCK_SHARE = 0.001        # observed 0: orders > 2 minutes from their purchase event
ORDER_EVENT_MAX_GAP_S = 120        # the 2 minutes above


# ============================================================ source files
def record_source_files(spark: SparkSession, ctx: RunContext, files: list[SourceFile]) -> None:
    rows = [(f.path, f.source, f.contract, f.num_rows, f.size_bytes, f.partition, ctx.run_id)
            for f in files]
    schema = ("path string, source string, contract string, num_rows bigint, "
              "size_bytes bigint, partition string, ingest_run_id string")
    spark.createDataFrame(rows, schema).writeTo(ctx.s.table("source_files")).append()


def check_rows_read(source: str, counts: list[dict], files: list[SourceFile]) -> int:
    """Rows Spark read must equal the row counts in the files' footers."""
    footer_rows = sum(f.num_rows for f in files)
    read_rows = sum(r["count"] for r in counts)
    if read_rows != footer_rows:
        raise DataQualityFailure(
            f"{source}: Spark read {read_rows:,} rows but the files' footers say "
            f"{footer_rows:,}. A reader is dropping or inventing rows. Nothing was published.")
    return read_rows


# ============================================================ quarantine
def write_quarantine(ctx: RunContext, source: str, rejected: DataFrame,
                     scope: str | None, has_rows: bool) -> None:
    """Replace the scope's quarantined rows for one source.

    The raw row is kept as JSON with the reason. The write happens even when
    there are no rejected rows, so rows an earlier run quarantined are cleared.
    """
    cond = F.col("source") == source
    if scope is not None:
        cond = cond & (F.col("period_month") == scope)
    payload = [c for c in rejected.columns
               if c not in ("reject_reason", "period_month", "source_file")]
    rows = rejected.select(
        F.lit(source).alias("source"), F.col("reject_reason").alias("reason"),
        "period_month", F.to_json(F.struct(*payload)).alias("record_json"),
        "source_file", F.lit(ctx.run_id).alias("ingest_run_id"))
    if not has_rows:
        rows = rows.limit(0)   # skip a second scan of the raw data when nothing was rejected
    ctx.stage(rows, ctx.s.table("quarantine")).overwrite(cond)


# ========================================================== reconciliation
def record_raw_counts(ctx: RunContext, source: str, counts: list[dict], scope: str | None):
    """Keep raw row counts per month and reject reason until the curated side is known."""
    raw: dict[str, dict[str, int]] = {}
    other_months = 0
    for r in counts:
        month, reason, n = r["period_month"], r["reject_reason"], r["count"]
        if scope is not None and month != scope:
            other_months += n     # read because of the arrival window, belongs to another month
            continue
        d = raw.setdefault(month, {"raw_rows": 0})
        d["raw_rows"] += n
        if reason:
            d[f"quarantined_{reason}"] = d.get(f"quarantined_{reason}", 0) + n
    ctx.facts.setdefault("reconciliation_raw", {})[source] = raw
    ctx.facts.setdefault("rows_read_for_other_months", {})[source] = other_months


def event_day_summary(spark: SparkSession, ctx: RunContext, scope: str | None) -> list[dict]:
    """One narrow pass over the staged events, one row per event day (~730).

    The reconciliation and the quality checks both need figures from all
    ~107 M curated events. Grouping by day once and adding up in Python reads
    the table once instead of twice; the figures are the same sums and maxima.
    """
    cached = getattr(ctx, "_event_days", None)
    if cached is not None and cached[0] == scope:
        return cached[1]
    s = ctx.s
    ev = spark.table(staging(s.table("events"))).filter(in_scope("event_ts", scope))
    prices = F.broadcast(spark.table(staging(s.table("products")))
                         .select("product_id", "list_price_ghs"))
    rows = [r.asDict() for r in ev.join(prices, "product_id", "left").groupBy("event_date").agg(
        F.count("*").alias("n"),
        F.sum(F.col("copies_received") - 1).alias("duplicates_removed"),
        F.max(F.when(F.length("arrival_partition") == C.DAILY_FOLDER_LEN,
                     F.datediff(F.to_date("arrival_partition"), F.col("event_date"))))
         .alias("max_days_late"),
        F.max(F.when(F.length("arrival_partition") == C.MONTHLY_FOLDER_LEN, F.months_between(
            F.to_date(F.concat("arrival_partition", F.lit("-01"))),
            F.trunc("event_date", "month")))).alias("max_legacy_months_late"),
        F.sum((F.col("event_type") == "view").cast("int")).alias("views"),
        F.sum(F.col("price_ghs").isNotNull().cast("int")).alias("priced"),
        F.sum(F.col("price_ghs").between(F.col("list_price_ghs") * EVENT_PRICE_BAND[0],
                                         F.col("list_price_ghs") * EVENT_PRICE_BAND[1])
              .cast("int")).alias("price_ok"),
    ).collect()]
    ctx._event_days = (scope, rows)
    return rows


def reconcile(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:
    s = ctx.s
    ol = spark.table(staging(s.table("order_lines"))).filter(in_scope("order_ts", scope))
    by_month: dict[str, dict] = {}
    for r in event_day_summary(spark, ctx, scope):
        m = by_month.setdefault(r["event_date"].strftime("%Y-%m"),
                                {"m": r["event_date"].strftime("%Y-%m"),
                                 "curated_rows": 0, "duplicates_removed": 0})
        m["curated_rows"] += r["n"]
        m["duplicates_removed"] += r["duplicates_removed"] or 0
    curated = {
        "clickstream": list(by_month.values()),
        "orders": ol.groupBy(F.date_format("order_ts", "yyyy-MM").alias("m")).agg(
            F.count("*").alias("curated_rows"),
            F.sum(F.col("export_copies") - 1).alias("duplicates_removed")),
    }
    # Removed duplicate copies are not thrown away: they sit in the quarantine
    # with a duplicate reason. Counted separately from the curated side, so the
    # check below is a real one.
    q = spark.table(staging(s.table("quarantine"))).filter(F.col("reason").isin(*DUPLICATE_REASONS))
    if scope is not None:
        q = q.filter(F.col("period_month") == scope)
    kept_copies: dict[tuple[str, str], int] = {
        (r["source"], r["period_month"]): r["count"]
        for r in q.groupBy("source", "period_month").count().collect()}

    out, problems = [], []
    for source, df in curated.items():
        # The tuning benchmark's window dedupe does not keep removed copies.
        window_mode = source == "clickstream" and ctx.facts.get("dedupe_strategy") == "window"
        cur = {r["m"]: (r if isinstance(r, dict) else r.asDict())
               for r in (df if isinstance(df, list) else df.collect())}
        raw = ctx.facts["reconciliation_raw"][source]
        for month in sorted(set(raw) | set(cur)):
            stages = dict(raw.get(month, {"raw_rows": 0}))
            c = cur.get(month, {"curated_rows": 0, "duplicates_removed": 0})
            stages["curated_rows"] = int(c["curated_rows"])
            stages["duplicates_removed"] = int(c["duplicates_removed"] or 0)
            stages["duplicate_copies_in_quarantine"] = kept_copies.get((source, month), 0)
            quarantined = sum(v for k, v in stages.items() if k.startswith("quarantined_"))
            stages["unexplained"] = (stages["raw_rows"] - stages["curated_rows"]
                                     - stages["duplicates_removed"] - quarantined)
            if stages["unexplained"] != 0:
                problems.append(f"{source} {month}: {stages}")
            # Checked per month, so errors in two months cannot cancel out.
            if (stages["duplicates_removed"] != stages["duplicate_copies_in_quarantine"]
                    and not window_mode):
                problems.append(
                    f"{source} {month}: {stages['duplicates_removed']:,} duplicate copies "
                    f"removed but {stages['duplicate_copies_in_quarantine']:,} kept in the "
                    "quarantine; every removed copy must be kept as evidence")
            out += [(ctx.run_id, source, month, k, int(v)) for k, v in stages.items()]
    spark.createDataFrame(out, "ingest_run_id string, source string, period_month string, "
                               "stage string, rows bigint") \
         .writeTo(s.table("reconciliation")).append()
    totals: dict[str, dict[str, int]] = {}
    for _, source, _, stage, n in out:
        totals.setdefault(source, {}).setdefault(stage, 0)
        totals[source][stage] += n
    ctx.facts["reconciliation_totals"] = totals
    if problems:
        raise DataQualityFailure("rows not accounted for:\n  " + "\n  ".join(problems[:20]))


# ================================================================== checks
_DQ_SCHEMA = T.StructType([
    T.StructField("ingest_run_id", T.StringType(), False),
    T.StructField("check_name", T.StringType(), False),
    T.StructField("severity", T.StringType(), False),
    T.StructField("passed", T.BooleanType(), False),
    T.StructField("observed", T.DoubleType()),
    T.StructField("threshold", T.DoubleType()),
    T.StructField("detail", T.StringType()),
    T.StructField("checked_at", T.TimestampType(), False),
])


def _ratio(num, den) -> float:
    """Share of good rows; with no rows nothing is wrong, so 1.0."""
    return float(num or 0) / float(den) if den else 1.0


def _rate(num, den) -> float:
    """Share of bad rows; with no rows nothing is wrong, so 0.0."""
    return float(num or 0) / float(den) if den else 0.0


def _event_checks(spark: SparkSession, ctx: RunContext, scope: str | None, check) -> dict:
    """Event lateness, view share and price checks; returns the event day figures."""
    # The events figures come from the same one pass as the reconciliation.
    day_rows = event_day_summary(spark, ctx, scope)

    def _max(k):
        vals = [r[k] for r in day_rows if r[k] is not None]
        return max(vals) if vals else None
    e = {"n": sum(r["n"] for r in day_rows),
         "max_days_late": _max("max_days_late"),
         "max_legacy_months_late": _max("max_legacy_months_late"),
         "views": sum(r["views"] or 0 for r in day_rows),
         "priced": sum(r["priced"] or 0 for r in day_rows),
         "price_ok": sum(r["price_ok"] or 0 for r in day_rows),
         "days": [r["event_date"] for r in day_rows]}
    check("arrival_lateness_within_window", "error", e["max_days_late"],
          C.ARRIVAL_LATENESS_DAYS,
          (e["max_days_late"] or 0) <= C.ARRIVAL_LATENESS_DAYS
          and (e["max_legacy_months_late"] or 0) <= MAX_LEGACY_MONTHS_LATE,
          "a one-month reprocess only reads this many days of later arrivals")
    views = _ratio(e["views"], e["n"])
    check("views_share_of_events", "warn", views, MIN_VIEW_SHARE,
          views >= MIN_VIEW_SHARE, "would collapse if event names changed again")
    price_share = _ratio(e["price_ok"], e["priced"])
    check("event_price_within_list_price_band", "error", price_share, MIN_EVENT_PRICE_IN_BAND,
          price_share >= MIN_EVENT_PRICE_IN_BAND, "shown price between 50% and 100% of list price")
    return e


def _quarantine_checks(ctx: RunContext, check) -> None:
    """Quarantine rate per source, from the reconciliation."""
    # Quarantine rates, from the reconciliation.
    for source, st in ctx.facts["reconciliation_totals"].items():
        q = sum(v for k, v in st.items() if k.startswith("quarantined_"))
        rate = _rate(q, st.get("raw_rows", 0))
        check(f"quarantine_rate_{source}", "error", rate, MAX_QUARANTINE_RATE,
              rate <= MAX_QUARANTINE_RATE,
              f"{q:,} rows quarantined")


def _order_checks(ol: DataFrame, prices: DataFrame, check) -> None:
    """Order line price, net revenue and pending checks."""
    # Order lines.
    o = ol.join(prices, "product_id", "left").agg(
        F.count("*").alias("n"),
        F.sum(F.when(F.col("promo_code") == "FREEGIFT", F.col("unit_price_ghs") == 0)
              .otherwise(F.col("unit_price_ghs") == F.col("list_price_ghs")).cast("int"))
         .alias("price_ok"),
        F.sum((F.col("net_ghs") < 0).cast("int")).alias("negative_net"),
        F.sum((~F.col("status_is_final")).cast("int")).alias("pending"),
    ).first()
    share = _ratio(o["price_ok"], o["n"])
    check("order_unit_price_matches_catalogue", "error", share, MIN_ORDER_PRICE_MATCH,
          share >= MIN_ORDER_PRICE_MATCH,
          "a unit or currency change in the export would break this")
    check("no_negative_net_revenue", "error", o["negative_net"], 0, o["negative_net"] == 0)
    pending = _rate(o["pending"], o["n"])
    check("pending_status_share", "warn", pending, MAX_PENDING_SHARE,
          pending <= MAX_PENDING_SHARE, "pending lines are counted as booked revenue")


def _order_event_link_checks(ev: DataFrame, ol: DataFrame, check) -> None:
    """Orders against their own purchase events: linked and on the clock."""
    # Every order should sit within 2 minutes of its own purchase events.
    # This is what proves the clock fix is right.
    buys = ev.filter("event_type = 'purchase'").groupBy("order_id").agg(
        F.max("event_ts").alias("last_buy"))
    orders = ol.groupBy("order_id").agg(F.max("order_ts").alias("order_ts"))
    lk = orders.join(buys, "order_id", "left").agg(
        F.count("*").alias("orders"),
        F.sum(F.col("last_buy").isNull().cast("int")).alias("unlinked"),
        F.sum((~(F.unix_timestamp("order_ts") - F.unix_timestamp("last_buy"))
               .between(0, ORDER_EVENT_MAX_GAP_S)).cast("int")).alias("off_clock"),
    ).first()
    unlinked = _rate(lk["unlinked"], lk["orders"])
    check("orders_have_purchase_events", "error", unlinked, MAX_UNLINKED_ORDER_SHARE,
          unlinked <= MAX_UNLINKED_ORDER_SHARE)
    off = _rate(lk["off_clock"], lk["orders"])
    check("order_ts_within_2_min_of_purchase_event", "error", off, MAX_OFF_CLOCK_SHARE,
          off <= MAX_OFF_CLOCK_SHARE,
          "catches a new clock fault or a wrong correction window")


def _correction_checks(spark: SparkSession, s, check) -> None:
    """Finance corrections landed and followed up."""
    # Finance corrections.
    # Checked against every month, not only the scope: the list is classified
    # against all order lines, so a month run marks a new correction for another
    # month "applied" without merging it. That must stop the publish.
    fc = spark.table(staging(s.table("finance_corrections")))
    all_lines = spark.table(staging(s.table("order_lines")))
    applied = F.broadcast(fc.filter("outcome = 'applied'")).join(
        all_lines.select("order_id", "line_no", "discount_ghs", "order_ts"),
        ["order_id", "line_no"])
    missed = (applied.filter(F.col("discount_ghs") != F.col("correct_discount_ghs"))
              .groupBy(F.date_format("order_ts", "yyyy-MM").alias("m")).count().collect())
    not_landed = sum(r["count"] for r in missed)
    check("applied_corrections_landed", "error", not_landed, 0, not_landed == 0,
          "" if not missed else "not merged in month(s) " + ", ".join(
              sorted(r["m"] for r in missed)) + ": reprocess those months or rebuild")
    unresolved = fc.filter("outcome NOT IN ('applied', 'duplicate_in_file')").count()
    check("corrections_needing_finance_follow_up", "warn", unresolved, 0, unresolved == 0,
          "orphan or conflicting rows; listed in curated.finance_corrections")


def _coverage_check(scope: str | None, e: dict, check) -> None:
    """Every day in scope has events, apart from the known dark days."""
    # Every day in scope has events, apart from the known dark days.
    if scope is None:
        first, last = C.HISTORY_START, C.HISTORY_END
    else:
        start, end = month_bounds(scope)
        first, last = start.date(), end.date() - dt.timedelta(days=1)
    days = set(e["days"] or [])
    missing = [d for d in (first + dt.timedelta(days=i) for i in range((last - first).days + 1))
               if d not in days and d not in C.DARK_DAYS]
    check("no_unexplained_days_without_events", "warn", len(missing), 0, not missing,
          ", ".join(map(str, missing[:10])))


def run_checks(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:
    """Checks that catch what a schema check cannot: units, clocks, coverage.

    "error" checks stop the run before publishing. "warn" checks are recorded
    and printed only.
    """
    s = ctx.s
    ev = spark.table(staging(s.table("events"))).filter(in_scope("event_ts", scope))
    ol = spark.table(staging(s.table("order_lines"))).filter(in_scope("order_ts", scope))
    prices = F.broadcast(spark.table(staging(s.table("products")))
                         .select("product_id", "list_price_ghs"))
    results: list[tuple] = []

    def check(name, severity, observed, threshold, passed, detail=""):
        results.append((ctx.run_id, name, severity, bool(passed),
                        None if observed is None else float(observed),
                        None if threshold is None else float(threshold), detail,
                        dt.datetime.now(dt.UTC).replace(tzinfo=None)))
        mark = "ok  " if passed else ("FAIL" if severity == "error" else "warn")
        print(f"   [{mark}] {name}: observed={observed} threshold={threshold} {detail}")

    e = _event_checks(spark, ctx, scope, check)
    _quarantine_checks(ctx, check)
    _order_checks(ol, prices, check)
    _order_event_link_checks(ev, ol, check)
    _correction_checks(spark, s, check)
    _coverage_check(scope, e, check)

    spark.createDataFrame(results, _DQ_SCHEMA).writeTo(s.table("dq_results")).append()
    failed = [r[1] for r in results if r[2] == "error" and not r[3]]
    ctx.facts["dq_failed"] = failed
    if failed:
        raise DataQualityFailure(
            f"data quality checks failed: {failed}. Nothing was published; main is unchanged. "
            f"Details: SELECT * FROM {s.table('dq_results')} WHERE ingest_run_id = '{ctx.run_id}'")


# ======================================================== mart reconciliation
# Additive measures that must be equal in the curated tables and the marts.
MART_ORDER_MEASURES = ("order_lines", "units", "gross_ghs", "discount_ghs", "net_ghs")
# Event types that always have a product, hence a category: their per-category
# rows must add up to the ALL row exactly. (Searches may have no product.)
MART_PRODUCT_EVENTS = ("views", "cart_adds", "wishlists", "purchase_events")


def mart_differences(expected: dict, actual: dict, label: str) -> list[str]:
    """Every measure whose value differs, as readable lines (empty = all equal)."""
    return [f"{label} {k}: expected {expected[k]:,}, mart has {actual.get(k)}"
            for k in expected if actual.get(k) != expected[k]]


def check_marts(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:
    """Reconcile the marts with the curated tables before anything is published.

    The quality gate runs before the marts exist, so without this a mart bug
    (a lost hour, a double-counted roll-up row) would go out unchecked.
    Exact equality on the scope:

      events     curated events = hourly ALL-row events + events outside the
                 mart's hours (counted, named, never silently lost);
      orders     booked units, gross, discount, net and non-cancelled lines
                 in curated = the hourly ALL row = the sum of the category rows;
      roll-up    events of every product event type: categories = ALL row;
      daily      daily_category_activity = hourly_activity, per measure.

    Cheap: the marts are small, order lines are 5 M rows, and the event counts
    come from the reconciliation or from partition-pruned scans.
    """
    from .marts import CATEGORIES_ALL, mart_window  # marts does not import quality

    s = ctx.s
    start, end = mart_window(scope)
    in_hours = (F.col("event_ts") >= F.lit(start)) & (F.col("event_ts") < F.lit(end))
    ev = spark.table(staging(s.table("events"))).filter(in_scope("event_ts", scope))
    outside = ev.filter(~in_hours).count()
    curated_events = ctx.facts["reconciliation_totals"]["clickstream"]["curated_rows"]

    st = F.col("status")
    booked = st.isin("delivered", "pending")
    ol = (spark.table(staging(s.table("order_lines"))).filter(in_scope("order_ts", scope))
          .filter((F.col("order_ts") >= F.lit(start)) & (F.col("order_ts") < F.lit(end))))
    o = ol.agg(F.sum((st != "cancelled").cast("long")).alias("order_lines"),
               F.sum(F.when(booked, F.col("quantity"))).alias("units"),   # mart name: units
               *[F.sum(F.when(booked, F.col(c))).alias(c)
                 for c in ("gross_ghs", "discount_ghs", "net_ghs")]).first()
    curated_orders = {k: o[k] or 0 for k in MART_ORDER_MEASURES}
    curated_orders["units"] = int(curated_orders["units"])   # the mart stores units as long

    hourly = spark.table(staging(s.table("hourly_activity"))).filter(in_scope("hour_start", scope))
    is_all = F.col("category") == CATEGORIES_ALL
    event_cols = ("views", "searches", "cart_adds", "wishlists", "purchase_events")
    h = hourly.agg(
        *[F.sum(F.when(is_all, F.col(c))).alias(f"all_{c}")
          for c in event_cols + MART_ORDER_MEASURES],
        *[F.sum(F.when(~is_all, F.col(c))).alias(f"cat_{c}")
          for c in MART_PRODUCT_EVENTS + MART_ORDER_MEASURES]).first()
    daily_measures = ("units", "gross_ghs", "discount_ghs", "net_ghs") + event_cols
    d = (spark.table(staging(s.table("daily_category_activity")))
         .filter(in_scope("activity_date", scope)).filter(is_all)
         .agg(*[F.sum(c).alias(c) for c in daily_measures]).first())

    all_row = {k: h[f"all_{k}"] for k in MART_ORDER_MEASURES}
    mart_events = sum(int(h[f"all_{c}"] or 0) for c in event_cols)
    problems = []
    if mart_events + outside != curated_events:
        problems.append(f"events: curated {curated_events:,} but mart {mart_events:,} "
                        f"+ outside the mart's hours {outside:,}")
    problems += mart_differences(curated_orders, all_row, "orders (curated vs ALL row)")
    problems += mart_differences(
        {k: h[f"all_{k}"] for k in MART_PRODUCT_EVENTS + MART_ORDER_MEASURES},
        {k: h[f"cat_{k}"] for k in MART_PRODUCT_EVENTS + MART_ORDER_MEASURES},
        "roll-up (ALL row vs sum of categories)")
    problems += mart_differences({k: h[f"all_{k}"] for k in daily_measures},
                                 {k: d[k] for k in daily_measures}, "daily vs hourly (ALL)")

    ctx.facts["mart_reconciliation"] = {
        "curated_events": curated_events, "mart_events": mart_events,
        "events_outside_mart_hours": outside,
        "booked_net_ghs": str(curated_orders["net_ghs"]), "problems": problems}
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    detail = (f"curated {curated_events:,} events = mart {mart_events:,} + {outside:,} outside "
              f"the mart's hours; booked net GHS {curated_orders['net_ghs']:,} in curated, "
              "hourly ALL row, categories and daily")
    row = (ctx.run_id, "marts_reconcile_with_curated", "error", not problems,
           float(len(problems)), 0.0, detail if not problems else "; ".join(problems)[:2000], now)
    spark.createDataFrame([row], _DQ_SCHEMA).writeTo(s.table("dq_results")).append()
    print(f"   [{'ok  ' if not problems else 'FAIL'}] marts_reconcile_with_curated: {detail}")
    if problems:
        raise DataQualityFailure("the marts do not reconcile with the curated tables; "
                                 "nothing was published:\n  " + "\n  ".join(problems[:20]))
