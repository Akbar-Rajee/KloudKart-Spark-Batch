"""Marts built from the curated tables on the staging branch.

hourly_activity
    Events and order revenue per hour and category, plus a whole-site row
    (category = 'ALL'). Every promotion starts and ends on the hour, so a
    promotion's figures and its baseline are sums of rows from this small
    table (about 90 k rows for two years). Nobody has to scan 100 M events
    again. Only the months in scope are rebuilt.

daily_category_activity
    The same figures per day and category (migration M001).

promo_performance / promo_baseline_days
    One row per promotion: what happened in its window, against the average
    of the same clock window on comparable ordinary days. Rebuilt whole on
    every run because it is tiny, so a one-month reprocess cannot leave it out
    of step with the curated tables.

Definitions (also in docs/data_findings.md, "How lift is measured", and the memo):
* net revenue = gross - discount, for delivered and pending lines. Cancelled
  lines never count. Returned lines are reported on their own because the
  money went back.
* comparable ordinary day = same weekday as the promotion, within 5 weeks
  either side, same season (Dec 1-24 peak, Jan 1-10 lull, otherwise normal),
  no promotion of any kind, and not a dark day.
* bulk buyer = a customer whose median line quantity is 10 or more (one
  reseller account). Their orders are real revenue but land at random, a few
  a day, each worth hundreds of normal orders. Lift is shown with and
  without them.
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import config as C
from .runs import RunContext, staging
from .scope import in_scope, month_bounds

CATEGORIES_ALL = "ALL"
BASELINE_WEEKS = 5
BULK_MEDIAN_QTY = 10

# How far a promotion's figures can be trusted (grade_promotions; docs/improvement.md).
MIN_FIRM_BASELINE_DAYS = 4      # fewer comparable days: the "normal" is a guess
MAX_FIRM_PENDING_SHARE = 0.25   # more revenue still pending: the figure will move
BULK_SHARE_NOTE = 0.05          # bulk buyer above this share of window revenue: say so (not a downgrade)
MIN_DAYS_FOR_RANGE = 2          # a standard deviation, so a range, needs two comparable days
# Retail seasons seen in the daily series (docs/data_findings.md, F-14)
DECEMBER_PEAK_LAST_DAY = 24     # 1-24 December: about 1.47x an ordinary day
JANUARY_LULL_LAST_DAY = 10      # 1-10 January: about 0.76x
# Two-sided 95 % Student t for n-1 degrees of freedom (n = baseline days, 2..10).
T95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365,
       8: 2.306, 9: 2.262}


def bulk_buyers(order_lines: DataFrame) -> DataFrame:
    return (order_lines.groupBy("customer_id")
            .agg(F.expr("percentile(quantity, 0.5)").alias("median_qty"))
            .filter(F.col("median_qty") >= BULK_MEDIAN_QTY)
            .select("customer_id", F.lit(True).alias("is_bulk")))


def mart_window(scope: str | None) -> tuple[dt.datetime, dt.datetime]:
    """The hours the hourly mart covers: [start, end).

    The full history starts on 2024-09-30, so the sessions that began that
    evening count (D-6), and ends with 2026-09-30. Events of 2026-10-01 (D-7:
    sessions running past the last midnight; no order falls on that day) stay
    in curated.events but are outside the mart. The mart reconciliation
    (quality.check_marts) counts them explicitly, so they are never lost
    silently.
    """
    if scope is None:
        return (dt.datetime.combine(C.EARLIEST_PLAUSIBLE, dt.time()),
                dt.datetime.combine(C.HISTORY_END + dt.timedelta(days=1), dt.time()))
    return month_bounds(scope)


def hourly_activity(events: DataFrame, order_lines: DataFrame, bulk: DataFrame,
                    scope: str | None, run_id: str) -> DataFrame:
    ev = events.filter(in_scope("event_ts", scope)).withColumn(
        "hour_start", F.date_trunc("hour", "event_ts"))
    t = F.col("event_type")
    e = (ev.rollup("hour_start", "category").agg(
            F.sum((t == "view").cast("long")).alias("views"),
            F.sum((t == "search").cast("long")).alias("searches"),
            F.sum((t == "cart_add").cast("long")).alias("cart_adds"),
            F.sum((t == "wishlist").cast("long")).alias("wishlists"),
            F.sum((t == "purchase").cast("long")).alias("purchase_events"),
            F.grouping_id().alias("_g"))
         # rollup also yields (NULL hour) and (hour, NULL category = searches);
         # keep real categories and the per-hour total only
         .filter("hour_start IS NOT NULL AND (_g = 1 OR category IS NOT NULL)")
         .withColumn("category", F.when(F.col("_g") == 1, CATEGORIES_ALL)
                     .otherwise(F.col("category"))).drop("_g"))

    ol = (order_lines.filter(in_scope("order_ts", scope))
          .join(F.broadcast(bulk), "customer_id", "left")
          .withColumn("hour_start", F.date_trunc("hour", "order_ts")))
    st = F.col("status")
    booked = st.isin("delivered", "pending")
    bulk_c = F.coalesce(F.col("is_bulk"), F.lit(False))
    dec0 = F.lit(0).cast("decimal(18,2)")
    o = (ol.rollup("hour_start", "category").agg(
            F.countDistinct(F.when(st != "cancelled", F.col("order_id"))).alias("orders"),
            F.countDistinct(F.when((st != "cancelled") & bulk_c, F.col("order_id")))
             .alias("bulk_orders"),
            F.sum((st != "cancelled").cast("long")).alias("order_lines"),
            F.sum(F.when(booked, F.col("quantity")).otherwise(0)).cast("long").alias("units"),
            F.sum(F.when(booked, F.col("gross_ghs")).otherwise(dec0)).alias("gross_ghs"),
            F.sum(F.when(booked, F.col("discount_ghs")).otherwise(dec0)).alias("discount_ghs"),
            F.sum(F.when(booked, F.col("net_ghs")).otherwise(dec0)).alias("net_ghs"),
            F.sum(F.when(booked & bulk_c, F.col("net_ghs")).otherwise(dec0)).alias("bulk_net_ghs"),
            F.sum(F.when(st == "returned", F.col("net_ghs")).otherwise(dec0)).alias("returned_net_ghs"),
            F.sum(F.when(st == "cancelled", F.col("net_ghs")).otherwise(dec0)).alias("cancelled_net_ghs"),
            F.sum(F.when(st == "pending", F.col("net_ghs")).otherwise(dec0)).alias("pending_net_ghs"),
            F.sum(F.when(booked & (F.col("discount_ghs") != F.col("discount_ghs_exported")), 1)
                  .otherwise(0)).cast("long").alias("corrected_lines"),
            F.grouping_id().alias("_g"))
         .filter("hour_start IS NOT NULL AND (_g = 1 OR category IS NOT NULL)")
         .withColumn("category", F.when(F.col("_g") == 1, CATEGORIES_ALL)
                     .otherwise(F.col("category"))).drop("_g"))

    # Complete grid: every hour x category, so quiet hours are zeros, not gaps.
    g_start, g_end = mart_window(scope)
    spark = events.sparkSession
    cats = [r[0] for r in order_lines.select("category").distinct().collect() if r[0]] \
        + [CATEGORIES_ALL]
    grid = spark.sql(
        f"SELECT explode(sequence(TIMESTAMP'{g_start}', TIMESTAMP'{g_end}' - INTERVAL 1 HOUR, "
        f"INTERVAL 1 HOUR)) AS hour_start").crossJoin(
        spark.createDataFrame([(c,) for c in sorted(cats)], "category string"))
    zero_long = ["views", "searches", "cart_adds", "wishlists", "purchase_events", "orders",
                 "bulk_orders", "order_lines", "units", "corrected_lines"]
    zero_dec = ["gross_ghs", "discount_ghs", "net_ghs", "bulk_net_ghs", "returned_net_ghs",
                "cancelled_net_ghs", "pending_net_ghs"]
    out = grid.join(e, ["hour_start", "category"], "left").join(o, ["hour_start", "category"], "left")
    out = out.fillna(0, subset=zero_long)
    for c in zero_dec:
        out = out.withColumn(c, F.coalesce(F.col(c), dec0))
    return out.select("hour_start", "category", *zero_long[:5], "orders", "bulk_orders",
                      "order_lines", "units", *zero_dec, "corrected_lines",
                      F.lit(run_id).alias("ingest_run_id"))


def _replace_scope(ctx: RunContext, df: DataFrame, table: str, col: str,
                   scope: str | None) -> None:
    """Replace the scope's rows of a small mart on staging.

    overwrite(filter) only drops whole files, and a mart's files may hold more
    than the month (daily_category_activity is yearly; hourly_activity was
    yearly before M006 and keeps those files until its next full rebuild), so a
    one-month replace is a DELETE (copy-on-write: only files holding rows of
    the month are rewritten) followed by an append. Both commits land on
    staging and are published together.
    """
    if scope is None:
        ctx.stage(df, table).overwrite(F.lit(True))
        return
    start, end = month_bounds(scope)
    lit = (lambda v: f"DATE'{v.date()}'") if col.endswith("_date") else (lambda v: f"TIMESTAMP'{v}'")
    df.sparkSession.sql(f"DELETE FROM {staging(table)} "
                        f"WHERE {col} >= {lit(start)} AND {col} < {lit(end)}")
    ctx.stage(df, table).append()


def daily_category_activity(hourly: DataFrame, promos: DataFrame, scope: str | None,
                            run_id: str) -> DataFrame:
    """Day x category roll-up of hourly_activity (migration M001, for Adwoa).

    Built from the hourly mart, not from the 100 M events again: one day is
    the sum of its 24 hours (an order never spans two hours, so order counts
    add up exactly).
    """
    day = F.to_date("hour_start")
    sums = ["views", "searches", "cart_adds", "wishlists", "purchase_events", "orders",
            "bulk_orders", "units", "gross_ghs", "discount_ghs", "net_ghs", "bulk_net_ghs",
            "returned_net_ghs", "pending_net_ghs"]
    d = (hourly.filter(in_scope("hour_start", scope))
         .groupBy(day.alias("activity_date"), "category")
         .agg(*[F.sum(c).alias(c) for c in sums]))
    # A day "had a promotion" for a category if a promotion on that category,
    # or a site-wide one, touched it; the ALL row if any promotion did.
    promo_days = promos.select(
        "category", F.explode(F.sequence(F.to_date("starts_at"),
                                         F.to_date(F.col("ends_at") - F.expr("INTERVAL 1 SECOND"))))
        .alias("activity_date"))
    any_day = promo_days.select("activity_date").distinct()
    site_wide = promo_days.filter(F.col("category") == CATEGORIES_ALL).select("activity_date")
    by_cat = promo_days.filter(F.col("category") != CATEGORIES_ALL).distinct()
    flagged = (d.join(F.broadcast(by_cat.withColumn("_c", F.lit(True))),
                      ["activity_date", "category"], "left")
                .join(F.broadcast(site_wide.distinct().withColumn("_s", F.lit(True))),
                      "activity_date", "left")
                .join(F.broadcast(any_day.withColumn("_a", F.lit(True))), "activity_date", "left"))
    had = F.when(F.col("category") == CATEGORIES_ALL, F.coalesce("_a", F.lit(False))) \
           .otherwise(F.coalesce("_c", "_s", F.lit(False)))
    return flagged.select(
        "activity_date", "category", *sums[:8], "gross_ghs", "discount_ghs", "net_ghs",
        (F.col("net_ghs") - F.col("bulk_net_ghs")).alias("retail_net_ghs"),
        "returned_net_ghs", "pending_net_ghs", had.alias("had_promotion"),
        F.lit(run_id).alias("ingest_run_id"))


def season(d: F.Column) -> F.Column:
    """Retail season of a date, as seen in the daily series (docs/data_findings.md, F-14)."""
    m, day = F.month(d), F.dayofmonth(d)
    return (F.when((m == 12) & (day <= DECEMBER_PEAK_LAST_DAY), "december_peak")  # noqa: PLR2004 - month 12 = December
            .when((m == 1) & (day <= JANUARY_LULL_LAST_DAY), "january_lull")
            .otherwise("normal"))


def promo_performance(spark: SparkSession, promos: DataFrame, hourly: DataFrame,
                      run_id: str) -> tuple[DataFrame, DataFrame]:
    p = promos.select("promo_code", "promo_name", "category", "kind", "discount_pct",
                      "starts_at", "ends_at",
                      F.to_date("starts_at").alias("promo_date"),
                      ((F.unix_timestamp("ends_at") - F.unix_timestamp("starts_at")) / 3600)
                      .cast("int").alias("hours"))

    # Days touched by any promotion are never "ordinary".
    promo_days = promos.select(F.explode(F.sequence(
        F.to_date("starts_at"), F.to_date(F.col("ends_at") - F.expr("INTERVAL 1 SECOND"))))
        .alias("d")).distinct()
    dark = spark.createDataFrame([(d,) for d in C.DARK_DAYS], "d date")
    excluded = promo_days.unionByName(dark).withColumn("_x", F.lit(True))

    offsets = spark.createDataFrame(
        [(7 * k,) for k in range(-BASELINE_WEEKS, BASELINE_WEEKS + 1) if k], "off int")
    cand = (p.crossJoin(offsets)
            .withColumn("baseline_date", F.date_add("promo_date", F.col("off")))
            .filter(F.col("baseline_date").between(F.lit(C.HISTORY_START), F.lit(C.HISTORY_END)))
            .filter(season(F.col("baseline_date")) == season(F.col("promo_date")))
            .join(F.broadcast(excluded), F.col("baseline_date") == F.col("d"), "left")
            .filter(F.col("_x").isNull())
            .select("promo_code", "baseline_date", "off"))
    baseline_days = cand.select("promo_code", "baseline_date",
                                F.lit(run_id).alias("ingest_run_id"))

    metrics = ["views", "cart_adds", "purchase_events", "orders", "bulk_orders", "units",
               "gross_ghs", "discount_ghs", "net_ghs", "bulk_net_ghs", "pending_net_ghs",
               "corrected_lines"]
    h = hourly.select("hour_start", "category", *metrics)

    def window_sum(frame: DataFrame, start: F.Column, end: F.Column, key: list[str], suffix=""):
        j = frame.join(h, (h.category == frame.scope_category)
                       & (h.hour_start >= start) & (h.hour_start < end))
        return j.groupBy(*key).agg(*[F.sum(m).alias(m + suffix) for m in metrics])

    pp = p.withColumn("scope_category", F.col("category"))

    def shift(c, days):
        return c + F.make_dt_interval(days=days)

    # Inside the promotion window, and the 24 h after it (pull-forward check).
    inside = window_sum(pp, pp.starts_at, pp.ends_at, ["promo_code"])
    after = window_sum(pp, pp.ends_at, shift(pp.ends_at, F.lit(1)), ["promo_code"], "_next24")

    # The same clock windows on each baseline day, then averaged across days.
    bd = pp.join(cand, "promo_code").withColumn("b_start", shift(F.col("starts_at"), F.col("off"))) \
           .withColumn("b_end", shift(F.col("ends_at"), F.col("off")))
    b_in = window_sum(bd, bd.b_start, bd.b_end, ["promo_code", "baseline_date"])
    b_next = window_sum(bd, bd.b_end, shift(bd.b_end, F.lit(1)), ["promo_code", "baseline_date"],
                        "_next24")
    base = (b_in.join(b_next, ["promo_code", "baseline_date"])
            .groupBy("promo_code").agg(
                F.count("*").alias("baseline_days"),
                *[F.avg(F.col(m).cast("double")).alias("base_" + m) for m in metrics],
                F.avg(F.col("net_ghs_next24").cast("double")).alias("base_next_24h_net_ghs"),
                F.avg((F.col("net_ghs") - F.col("bulk_net_ghs")).cast("double"))
                 .alias("base_retail_net_ghs"),
                F.stddev_samp((F.col("net_ghs") - F.col("bulk_net_ghs")).cast("double"))
                 .alias("base_retail_net_sd")))

    def lift(a, b):
        return F.when(F.col(b) > 0, F.col(a).cast("double") / F.col(b) - 1)

    out = (p.join(inside, "promo_code", "left").join(after, "promo_code", "left")
           .join(base, "promo_code", "left")
           .withColumn("retail_net_ghs", F.col("net_ghs") - F.col("bulk_net_ghs"))
           .select(
               "promo_code", "promo_name", "category", "kind", "discount_pct",
               "starts_at", "ends_at",
               F.coalesce("baseline_days", F.lit(0)).alias("baseline_days"),
               "views", "cart_adds", "purchase_events", "orders", "bulk_orders", "units",
               "gross_ghs", "discount_ghs", "net_ghs", "retail_net_ghs",
               "base_views", "base_cart_adds", "base_purchase_events", "base_orders",
               "base_gross_ghs", "base_discount_ghs", "base_net_ghs", "base_retail_net_ghs",
               lift("views", "base_views").alias("views_lift"),
               lift("orders", "base_orders").alias("orders_lift"),
               lift("net_ghs", "base_net_ghs").alias("net_lift"),
               lift("retail_net_ghs", "base_retail_net_ghs").alias("retail_net_lift"),
               (F.col("net_ghs") - F.col("base_net_ghs")).alias("incremental_net_ghs"),
               (F.col("retail_net_ghs") - F.col("base_retail_net_ghs"))
               .alias("incremental_retail_net_ghs"),
               ((F.col("retail_net_ghs") - F.col("base_retail_net_ghs"))
                / F.col("base_retail_net_sd")).alias("retail_net_z"),
               F.when(F.col("views") > 0, F.col("orders") / F.col("views")).alias("view_to_order"),
               F.when(F.col("base_views") > 0, F.col("base_orders") / F.col("base_views"))
               .alias("base_view_to_order"),
               F.col("net_ghs_next24").cast("double").alias("next_24h_net_ghs"),
               "base_next_24h_net_ghs",
               F.when(F.col("net_ghs") != 0, F.col("pending_net_ghs") / F.col("net_ghs"))
               .cast("double").alias("pending_share"),
               F.col("corrected_lines").alias("corrections_applied"),
               "base_retail_net_sd", "bulk_net_ghs",
               F.lit(run_id).alias("ingest_run_id")))
    return grade_promotions(out).drop("base_retail_net_sd", "bulk_net_ghs"), baseline_days


def grade_promotions(perf: DataFrame) -> DataFrame:
    """How far each promotion's headline figure can be trusted, and why.

    retail_net_lift_low / _high
        95 % range of the retail lift, from how much the comparable ordinary
        days disagree with each other: the baseline mean +- t * sd / sqrt(n).
        A wide range means "normal" for that window is itself uncertain.
        _high is NULL when the lower end of the baseline could be zero or less.
    confidence
        firm            enough comparable days, figures settled, range above zero
        provisional     the lift is clear, but over a quarter of the window's
                        revenue is still pending: the figure will move
        weak            fewer than 4 comparable days, or the range includes
                        "no effect"
        not_measurable  no comparable ordinary day at all
    confidence_reasons
        Every reason that applies, in plain words, including ones that do not
        lower the grade (Finance corrections, bulk-buyer share).
    """
    n = F.col("baseline_days")
    t = F.coalesce(F.create_map(*[F.lit(x) for kv in T95.items() for x in kv])[n - 1],
                   F.lit(1.96))
    margin = t * F.col("base_retail_net_sd") / F.sqrt(n.cast("double"))
    base = F.col("base_retail_net_ghs")
    retail = F.col("retail_net_ghs").cast("double")
    low = F.when((n >= MIN_DAYS_FOR_RANGE) & (base + margin > 0), retail / (base + margin) - 1)
    high = F.when((n >= MIN_DAYS_FOR_RANGE) & (base - margin > 0), retail / (base - margin) - 1)

    pending = F.coalesce(F.col("pending_share"), F.lit(0.0))
    bulk_share = F.when(F.col("net_ghs") > 0,
                        F.col("bulk_net_ghs").cast("double") / F.col("net_ghs").cast("double"))

    def pct(c):
        return F.format_number(c * 100, 0)

    reasons = F.array_compact(F.array(
        F.when(n == 0, F.lit("no comparable ordinary day (same weekday, same season, no "
                             "other promotion) within 5 weeks")),
        F.when((n > 0) & (n < MIN_FIRM_BASELINE_DAYS),
               F.concat(F.lit("only "), n.cast("string"), F.lit(" comparable ordinary day(s)"))),
        F.when(n == 1, F.lit("one comparable day: no range can be given")),
        F.when((n >= MIN_DAYS_FOR_RANGE) & low.isNotNull() & (low <= 0),
               F.lit("the range includes no effect at all")),
        F.when(pending > MAX_FIRM_PENDING_SHARE,
               F.concat(pct(pending), F.lit(" % of the window's revenue is still pending "
                                            "(not yet delivered, cancelled or returned)"))),
        F.when(F.col("corrections_applied") > 0,
               F.concat(F.col("corrections_applied").cast("string"),
                        F.lit(" line(s) carry Finance's corrected discount"))),
        F.when(bulk_share > BULK_SHARE_NOTE,
               F.concat(pct(bulk_share), F.lit(" % of the window's revenue came from the bulk "
                                               "buyer (excluded from the retail lift)"))),
    ))
    confidence = (F.when(n == 0, "not_measurable")
                  .when((n < MIN_FIRM_BASELINE_DAYS) | (low <= 0), "weak")
                  .when(pending > MAX_FIRM_PENDING_SHARE, "provisional")
                  .otherwise("firm"))
    return (perf.withColumn("retail_net_lift_low", low)
                .withColumn("retail_net_lift_high", high)
                .withColumn("confidence", confidence)
                .withColumn("confidence_reasons", reasons))


def build(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:
    s = ctx.s
    events = spark.table(staging(s.table("events")))
    lines = spark.table(staging(s.table("order_lines")))
    bulk = bulk_buyers(lines).cache()
    ctx.facts["bulk_buyers"] = [r["customer_id"] for r in bulk.collect()]
    hourly = hourly_activity(events, lines, bulk, scope, ctx.run_id)
    _replace_scope(ctx, hourly, s.table("hourly_activity"), "hour_start", scope)

    # Read the hourly mart back from staging: it now holds every month,
    # not only the ones rebuilt in this run.
    all_hours = spark.table(staging(s.table("hourly_activity")))
    promos = spark.table(staging(s.table("promotions")))
    perf, days = promo_performance(spark, promos, all_hours, ctx.run_id)
    daily = daily_category_activity(all_hours, promos, scope, ctx.run_id)
    _replace_scope(ctx, daily, s.table("daily_category_activity"), "activity_date", scope)
    ctx.stage(perf, s.table("promo_performance")).overwrite(F.lit(True))
    ctx.stage(days, s.table("promo_baseline_days")).overwrite(F.lit(True))
    bulk.unpersist()
