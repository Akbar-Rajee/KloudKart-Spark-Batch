"""Data diagnosis: measure every suspected defect directly on the raw exports.

    python kk.py profile                        full history
    python kk.py --data dev --env dev profile   the small dev copy

It does not use the pipeline's cleaning rules on purpose. It reads the raw
files (explicit schemas, contracts checked) and answers one question per
check, so docs/data_findings.md can quote a number and the query behind it.
Nothing is written to the lake. Results go to evidence/findings/<env>/.
"""

from __future__ import annotations

import time

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from kloudkart.files import write_json_atomic

from .. import config as C
from .. import sources
from ..events import EVENT_PAYLOAD, arrival_upper_bound, read_events
from ..orders import CHANNELS, read_orders
from ..pipeline import parse_promotions
from ..session import build_session

SHOW_ROWS = 40                 # rows of a list result printed to the console; the JSON keeps all
SMALL_FILE_BYTES = 1_000_000   # files under 1 MB count as small files in the profile

RESULTS: dict[str, object] = {}


def rows(df: DataFrame, limit: int = 200) -> list[dict]:
    return [r.asDict(recursive=True) for r in df.limit(limit).collect()]


def record(key: str, value, show: bool = True):
    RESULTS[key] = value
    if show:
        print(f"\n### {key}")
        if isinstance(value, list):
            for r in value[:SHOW_ROWS]:
                print("  ", r)
            if len(value) > SHOW_ROWS:
                print(f"   ... {len(value) - SHOW_ROWS} more")
        else:
            print("  ", value)


def _profile_files(spark, ev_files, or_files) -> None:
    """File counts and sizes by contract, and the resent files."""
    files = spark.createDataFrame([f.__dict__ for f in ev_files + or_files])
    files = files.withColumn("micro_batch", F.col("path").contains("/mb-")) \
                 .withColumn("resend", F.col("path").contains("resend"))
    record("files_by_contract", rows(
        files.groupBy("source", "contract", "micro_batch").agg(
            F.count("*").alias("files"), F.sum("num_rows").alias("rows"),
            F.round(F.sum("size_bytes") / 1e6, 1).alias("mb"),
            F.round(F.expr("percentile(size_bytes, 0.5)") / 1e3, 1).alias("median_kb"),
            F.sum((F.col("size_bytes") < SMALL_FILE_BYTES).cast("int")).alias("files_under_1mb"))
        .orderBy("source", "contract", "micro_batch")))
    record("resend_files", rows(files.filter("resend").select("path", "num_rows")))


def _profile_events(spark, ev, orders, products) -> None:
    """Event findings: vocabulary, dark days, arrival lag, duplicates, prices, skew."""
    # --------------------------------------------- F-01 vocabulary split
    record("event_types_by_platform", rows(
        ev.groupBy("source_system", "source_event_type").count()
          .orderBy("source_system", "source_event_type")))
    record("platform_eras", rows(
        ev.groupBy("source_system").agg(F.min("event_ts").alias("first"),
                                        F.max("event_ts").alias("last"),
                                        F.count("*").alias("rows"))))

    # ---------------------------------------------------- dark days
    daily = ev.groupBy(F.to_date("event_ts").alias("d")).count()
    cal = spark.sql(f"SELECT explode(sequence(DATE'{C.HISTORY_START}', DATE'{C.HISTORY_END}')) d")
    record("days_without_events", rows(cal.join(daily, "d", "left_anti").orderBy("d")))
    od = orders.groupBy(F.to_date("order_ts").alias("d")).count()
    record("days_without_orders", rows(cal.join(od, "d", "left_anti").orderBy("d")))

    # --------------------------------------------- F-07 arrival lag
    lag = ev.withColumn("lag_h", (F.unix_timestamp(arrival_upper_bound(F.col("arrival_partition")))
                                  - F.unix_timestamp("event_ts")) / 3600)
    plat = lag.filter("source_system = 'platform'").withColumn(
        "days_late", F.datediff(F.to_date("arrival_partition"), F.to_date("event_ts")))
    record("platform_arrival_days_late", rows(
        plat.groupBy("days_late").count().orderBy("days_late")))
    record("legacy_events_filed_in_later_month", rows(
        lag.filter("source_system = 'legacy'").groupBy(
            (F.date_format("event_ts", "yyyy-MM") != F.col("arrival_partition")).alias("other_month"))
        .count()))
    record("events_in_a_different_month_than_their_arrival_folder", rows(
        ev.groupBy((F.date_format("event_ts", "yyyy-MM")
                    != F.substring("arrival_partition", 1, 7)).alias("crosses_month")).count()))

    # --------------------------------------------- F-04 duplicates
    w = Window.partitionBy("event_id")
    dup = (ev.withColumn("n", F.count(F.lit(1)).over(w))
             .withColumn("h", F.xxhash64(*EVENT_PAYLOAD))
             .withColumn("variants", F.size(F.collect_set("h").over(w)))
             .filter("n > 1"))
    record("duplicate_event_ids", rows(
        dup.groupBy("n", "variants").agg(F.countDistinct("event_id").alias("event_ids"),
                                         F.count("*").alias("rows"))))
    record("duplicate_rows_by_event_day_and_arrival", rows(
        dup.groupBy(F.to_date("event_ts").alias("event_day"), "arrival_partition")
           .count().orderBy("event_day", "arrival_partition")))

    # --------------------------------------------- F-02 anonymous + prices
    record("anonymous_marker", rows(
        ev.groupBy("source_system").agg(
            F.sum(F.col("customer_id").isNull().cast("int")).alias("anonymous_after_mapping"),
            F.count("*").alias("rows"))))
    pr = ev.filter("product_id IS NOT NULL").join(F.broadcast(products), "product_id") \
           .withColumn("ratio", F.col("price_ghs") / F.col("list_price_ghs"))
    record("event_price_vs_list_price", rows(
        pr.groupBy("source_system").agg(
            F.expr("percentile(ratio, array(0.01, 0.5, 0.99))").alias("p01_p50_p99"),
            F.min("ratio").alias("min"), F.max("ratio").alias("max"))))

    # --------------------------------------------- skew: products, customers
    tot = ev.count()
    record("events_total_raw", tot)
    record("top_products_share_of_events", rows(
        ev.groupBy("product_id").count()
          .withColumn("share", F.round(F.col("count") / tot, 4))
          .orderBy(F.desc("count")), 5))
    record("searches_without_product", rows(
        ev.groupBy("event_type", F.col("product_id").isNull().alias("no_product"),
                   F.col("price_ghs").isNull().alias("no_price")).count()
          .orderBy("event_type")))


def _profile_orders(ev, orders) -> None:
    """Order findings: re-exports, pending lines and the gateway clock skew."""
    # --------------------------------------------- orders: re-export, pending
    record("order_lines_per_export", rows(
        orders.groupBy("export_date", "source_system").agg(
            F.count("*").alias("lines"),
            F.min("order_ts_recorded").alias("first_order"),
            F.max("order_ts_recorded").alias("last_order"),
            F.round(F.avg((F.col("status") == "pending").cast("int")), 4).alias("pending_share"))
        .orderBy("export_date"), 40))
    wk = Window.partitionBy("order_id", "line_no")
    od2 = (orders.withColumn("copies", F.count(F.lit(1)).over(wk))
                 .withColumn("fin", F.xxhash64("quantity", "unit_price_ghs", "discount_ghs",
                                               "product_id", "order_ts_recorded", "channel"))
                 .withColumn("fin_variants", F.size(F.collect_set("fin").over(wk)))
                 .withColumn("status_variants", F.size(F.collect_set("status").over(wk))))
    record("order_line_copies", rows(
        od2.groupBy("copies", "fin_variants", "status_variants").agg(
            F.count("*").alias("rows"))))
    trans = (od2.filter("copies = 2")
             .groupBy("order_id", "line_no")
             .agg(F.max_by("status", "exported_at").alias("latest"),
                  F.min_by("status", "exported_at").alias("first")))
    record("reexport_status_transitions", rows(
        trans.groupBy("first", "latest").count().orderBy("first", "latest")))
    first_exp = orders.filter("export_date != '2026-01-05'")
    record("pending_share_by_day_of_month", rows(
        first_exp.groupBy(F.dayofmonth(F.date_add(F.last_day("order_ts_recorded"), 0))
                          .alias("month_len"),
                          F.dayofmonth("order_ts_recorded").alias("dom"))
        .agg(F.round(F.avg((F.col("status") == "pending").cast("int")), 3).alias("pending"))
        .filter("pending > 0").orderBy("month_len", "dom")))

    # --------------------------------------------- F-03 gateway clock skew
    buys = (ev.filter("event_type = 'purchase'").groupBy("order_id")
              .agg(F.max("event_ts").alias("last_purchase_event")))
    lines1 = orders.dropDuplicates(["order_id"])
    j = lines1.join(buys, "order_id", "left").withColumn(
        "offset_s", F.unix_timestamp("order_ts_recorded") - F.unix_timestamp("last_purchase_event"))
    record("orders_without_purchase_events", j.filter("last_purchase_event IS NULL").count())
    record("order_minus_purchase_event_seconds_by_month_channel", rows(
        j.groupBy(F.date_format("order_ts_recorded", "yyyy-MM").alias("month"), "channel")
         .agg(F.expr("percentile(offset_s, array(0.0, 0.5, 1.0))").alias("min_median_max"),
              F.count("*").alias("orders"))
         .orderBy("month", "channel"), 100))
    jc = j.withColumn("offset_after_fix", F.unix_timestamp("order_ts")
                      - F.unix_timestamp("last_purchase_event"))
    record("offset_after_correction_outside_5_to_60s", rows(
        jc.filter("offset_after_fix NOT BETWEEN 5 AND 60")
          .groupBy("channel", "ts_correction_seconds").count()))
    record("purchase_events_vs_order_lines", {
        "purchase_events_dedup": ev.filter("event_type = 'purchase'")
                                   .dropDuplicates(["event_id"]).count(),
        "order_lines_dedup": orders.dropDuplicates(["order_id", "line_no"]).count(),
    })


def _profile_customers(orders, products):
    """Customer findings on the deduplicated lines; returns those lines."""
    # --------------------------------------------- customers, gifts, resellers
    record("customer_id_format_by_export_system", rows(
        orders.groupBy("source_system").agg(F.min("customer_id"), F.max("customer_id"),
                                            F.count("*"))))
    dd = orders.dropDuplicates(["order_id", "line_no"]).withColumn(
        "net", F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
    tot_net = dd.agg(F.sum("net")).first()[0]
    record("free_gift_lines", rows(
        dd.groupBy((F.col("promo_code") == "FREEGIFT").alias("gift"),
                   (F.col("unit_price_ghs") == 0).alias("zero_price")).count()))
    record("top_customers_by_net_revenue", rows(
        dd.groupBy("customer_id").agg(
            F.count("*").alias("lines"), F.sum("quantity").alias("units"),
            F.expr("percentile(quantity, 0.5)").alias("median_qty"),
            F.round(F.sum("net") / tot_net, 4).alias("share_of_net"))
          .orderBy(F.desc("share_of_net")), 5))
    record("unit_price_matches_catalogue", rows(
        dd.join(F.broadcast(products), "product_id").groupBy(
            (F.col("unit_price_ghs") == F.col("list_price_ghs")).alias("matches"),
            (F.col("promo_code") == "FREEGIFT").alias("gift")).count()))
    record("cities", rows(dd.groupBy("city").count().orderBy(F.desc("count"))))
    record("status_mix", rows(dd.groupBy("status").count()))
    return dd


def _profile_promotions(spark, s, dd, products) -> None:
    """Promotion calendar overlaps and discounts missing inside promotion windows."""
    # --------------------------------------------- promotions calendar
    promos = parse_promotions(spark.read.schema(sources.PROMOTIONS_CSV)
                                .option("header", True).csv(str(s.promotions_file)))
    record("promotions", rows(promos.groupBy("kind", "category").count()))
    a, b = promos.alias("a"), promos.alias("b")
    record("overlapping_promotions", rows(
        a.join(b, (F.col("a.promo_code") < F.col("b.promo_code"))
               & (F.col("a.starts_at") < F.col("b.ends_at"))
               & (F.col("b.starts_at") < F.col("a.ends_at")))
         .select("a.promo_code", "a.category", "a.starts_at",
                 "b.promo_code", "b.category", "b.starts_at")))

    # --------------------------------------------- mis-recorded discounts
    # Lines inside each promotion's window and category: what share has a
    # discount, per channel? A channel far below the others lost its discounts.
    p = promos.select(F.col("promo_code").alias("p_code"), "starts_at", "ends_at",
                      F.col("category").alias("p_cat"))
    pw = (dd.join(F.broadcast(products.select("product_id", "category")), "product_id")
            .join(F.broadcast(p), (F.col("order_ts") >= F.col("starts_at"))
                  & (F.col("order_ts") < F.col("ends_at"))
                  & ((F.col("p_cat") == "ALL") | (F.col("p_cat") == F.col("category"))))
            .filter((F.col("promo_code") != "FREEGIFT") | F.col("promo_code").isNull()))
    record("promo_window_discounted_share_by_channel", rows(
        pw.groupBy(F.col("p_code").alias("promo_code"), "channel")
          .agg(F.round(F.avg((F.col("discount_ghs") > 0).cast("int")), 3).alias("disc_share"),
               F.count("*").alias("lines"))
          .groupBy("promo_code").pivot("channel", list(CHANNELS)).agg(F.first("disc_share"))
          .withColumn("gap", F.col("web") - F.col("app"))
          .orderBy(F.desc("gap")), 5))


def _profile_corrections(spark, s, dd) -> None:
    """How Finance's correction list matches the order lines."""
    # --------------------------------------------- corrections
    corr = spark.read.schema(sources.CORRECTIONS_CSV).option("header", True) \
                .csv(str(s.corrections_file))
    keys = dd.select("order_id", F.col("line_no").cast("string").alias("line_no"),
                     F.lit(True).alias("exists"), F.col("discount_ghs").alias("current"),
                     (F.col("quantity") * F.col("unit_price_ghs")).alias("gross"))
    cj = corr.join(keys, ["order_id", "line_no"], "left")
    record("corrections_summary", rows(
        cj.groupBy("reason", F.col("exists").isNotNull().alias("line_exists"))
          .agg(F.count("*").alias("rows"),
               F.countDistinct("order_id", "line_no").alias("distinct_lines"),
               F.sum(F.col("current").cast("double")).alias("current_discount_sum"),
               F.sum(F.col("correct_discount_ghs").cast("double")).alias("corrected_sum"))))
    record("corrections_exact_duplicate_rows", rows(
        corr.groupBy(*corr.columns).count().filter("count > 1")))
    record("corrections_same_line_different_amount", rows(
        corr.groupBy("order_id", "line_no").agg(F.countDistinct("correct_discount_ghs").alias("n"))
            .filter("n > 1")))


def profile(args) -> int:
    s = C.load_settings()
    t0 = time.time()
    spark = build_session("kk-profile-sources")
    out_dir = s.evidence_dir / "findings" / s.env
    out_dir.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------ files
    ev_files = sources.discover(s.clickstream_dir, "clickstream")
    or_files = sources.discover(s.orders_dir, "orders")
    _profile_files(spark, ev_files, or_files)

    products = spark.read.schema(sources.PRODUCTS).parquet(str(s.products_file))
    ev = read_events(spark, ev_files)
    orders = read_orders(spark, or_files).withColumn("export_date", F.col("arrival_partition"))

    _profile_events(spark, ev, orders, products)
    _profile_orders(ev, orders)
    dd = _profile_customers(orders, products)
    _profile_promotions(spark, s, dd, products)
    _profile_corrections(spark, s, dd)

    RESULTS["_meta"] = {"data_root": str(s.data_root), "seconds": round(time.time() - t0, 1),
                        "spark_app_id": spark.sparkContext.applicationId}
    write_json_atomic(out_dir / "profile.json", RESULTS)
    print(f"\nwrote {out_dir / 'profile.json'} in {time.time() - t0:.0f}s")
    return 0



def register(sub, common, month_arg) -> None:
    sub.add_parser("profile", help="measure the data defects on the raw exports") \
       .set_defaults(func=profile)
