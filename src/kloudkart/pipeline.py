"""The curated build. The full rebuild and the one-month reprocess both run it.

One code path, two scopes:

* scope = None       every month, every raw file, tables replaced whole.
* scope = "2025-11"  one month, only the arrival folders that can hold that
                     month's events, only that month's rows replaced.

Both scopes run the same functions, so "a one-month reprocess gives the same
result as a full rebuild" follows from the design. `python kk.py verify-month`
checks it on real data.

Steps inside a run (every write goes to the staging branch):

    1. apply pending schema migrations
    2. find and check the raw files (schema contracts)   -> audit.source_files
    3. reference tables (catalogue, promotion calendar)
    4. events        raw -> check -> remove duplicates -> staging
    5. order lines   raw -> check -> remove duplicates -> staging
    6. Finance corrections merged into order lines (tagged before and after)
    7. row reconciliation and data quality gate (a failure stops the publish)
    8. marts (hourly and daily activity, promotion performance)
    9. mart reconciliation: marts = curated, exactly (a failure stops the publish)
   10. publish: fast-forward main to staging on every table
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import events, marts, migrations, orders, quality, sources
from .runs import DataQualityFailure, RunContext, staging
from .scope import in_scope
from .tables import PUBLISHED_TABLES

FLASH_SALE_MAX_HOURS = 4   # promotions this short are flash sales; longer ones are day promotions


def parse_promotions(raw: DataFrame) -> DataFrame:
    """The promotion calendar. Times are local (= UTC). The end time is not included."""
    def ts(c: str):
        return F.to_timestamp(F.col(c), "yyyy-MM-dd HH:mm")
    starts, ends = ts("starts_at_local"), ts("ends_at_local")
    hours = (F.unix_timestamp(ends) - F.unix_timestamp(starts)) / 3600
    return raw.select(
        "promo_code", "promo_name", "category",
        F.col("hero_product_id").cast("int").alias("hero_product_id"),
        F.col("discount_pct").cast("int").alias("discount_pct"),
        starts.alias("starts_at"), ends.alias("ends_at"),
        F.when(hours <= FLASH_SALE_MAX_HOURS, "flash").otherwise("day").alias("kind"),
    )


def load_reference(spark: SparkSession, ctx: RunContext) -> None:
    """Check and stage the product catalogue and the promotion calendar."""
    s = ctx.s
    sources.check_parquet_schema(s.products_file, sources.PRODUCTS_ARROW)
    sources.check_csv_header(s.promotions_file, sources.PROMOTIONS_CSV.fieldNames())
    products = spark.read.schema(sources.PRODUCTS).parquet(str(s.products_file))
    promos = parse_promotions(
        spark.read.schema(sources.PROMOTIONS_CSV).option("header", True)
        .option("mode", "FAILFAST").csv(str(s.promotions_file)))
    bad = promos.filter(F.col("starts_at").isNull() | F.col("ends_at").isNull()
                        | (F.col("ends_at") <= F.col("starts_at"))).count()
    if bad:
        raise DataQualityFailure(f"{bad} promotion rows have an empty or unreadable time window")
    run = F.lit(ctx.run_id)
    ctx.stage(products.withColumn("ingest_run_id", run), s.table("products")).overwrite(F.lit(True))
    ctx.stage(promos.withColumn("ingest_run_id", run), s.table("promotions")).overwrite(F.lit(True))


def check_month_run_is_enough(spark: SparkSession, ctx: RunContext, scope: str) -> None:
    """Stop a month run whose new data changes something every month depends on.

    A month run rebuilds one month, but two inputs span the whole history: a
    product's category (copied into events and order lines of every month)
    and who counts as a bulk buyer (a customer's median quantity over all
    their lines). If either changed, the other months would keep the old
    value and no longer match a full rebuild, so nothing is published.
    """
    s = ctx.s
    # 1. Catalogue categories of products already on main.
    new_cat = spark.table(staging(s.table("products"))).select("product_id", "category")
    old_cat = spark.table(s.table("products")).select("product_id", "category")
    changed = (new_cat.alias("n").join(old_cat.alias("o"), "product_id")
               .filter(~F.col("n.category").eqNullSafe(F.col("o.category")))
               .select("product_id").limit(20).collect())
    if changed:
        raise DataQualityFailure(
            f"{len(changed)}+ products changed category (e.g. {changed[0]['product_id']}); "
            "every month carries the category, so run a full rebuild, not a month.")
    # 2. Bulk-buyer status of the customers who bought in the month: only their
    #    median can have moved.
    new_lines = spark.table(staging(s.table("order_lines")))
    buyers = F.broadcast(new_lines.filter(in_scope("order_ts", scope))
                         .select("customer_id").distinct())
    now = marts.bulk_buyers(new_lines.join(buyers, "customer_id")).withColumnRenamed(
        "is_bulk", "bulk_now")
    before = marts.bulk_buyers(spark.table(s.table("order_lines")).join(
        buyers, "customer_id")).withColumnRenamed("is_bulk", "bulk_before")
    flipped = (now.join(before, "customer_id", "full_outer")
               .filter(F.col("bulk_now").isNull() | F.col("bulk_before").isNull()).count())
    ctx.facts["bulk_status_changed"] = flipped
    if flipped:
        raise DataQualityFailure(
            f"{flipped} customer(s) crossed the bulk-buyer line with this month's data; "
            "bulk figures of every month depend on it, so run a full rebuild, not a month.")


def run(spark: SparkSession, ctx: RunContext, scope: str | None,
        publish: bool = True) -> list[str]:
    s = ctx.s

    with ctx.phase("schema_migrations"):
        # Tables and code move together: a build always runs against the
        # schema this code writes. Does nothing once every migration is in.
        ctx.facts["migrations_applied"] = migrations.apply_pending(spark, s, ctx.run_id)

    with ctx.phase("discover_and_validate_sources"):
        event_files = sources.discover(s.clickstream_dir, "clickstream")
        order_files = sources.discover(s.orders_dir, "orders")
        quality.record_source_files(spark, ctx, event_files + order_files)
        ctx.facts["raw_files"] = {"clickstream": len(event_files), "orders": len(order_files)}

    tables = [s.table(t) for t in PUBLISHED_TABLES]
    with ctx.phase("open_staging_branches"):
        ctx.open_staging(tables)

    with ctx.phase("reference"):
        load_reference(spark, ctx)
        products = F.broadcast(spark.table(staging(s.table("products"))))

    with ctx.phase("events"):
        events.build(spark, ctx, event_files, products, scope)

    with ctx.phase("order_lines"):
        orders.build(spark, ctx, order_files, products, scope)

    with ctx.phase("finance_corrections"):
        orders.apply_corrections(spark, ctx, scope)

    with ctx.phase("reconcile_and_quality_gate"):
        quality.reconcile(spark, ctx, scope)
        quality.run_checks(spark, ctx, scope)
        if scope is not None:
            check_month_run_is_enough(spark, ctx, scope)

    with ctx.phase("marts"):
        marts.build(spark, ctx, scope)

    with ctx.phase("reconcile_marts"):
        # The quality gate ran before the marts existed; this one checks them.
        quality.check_marts(spark, ctx, scope)

    if publish:
        with ctx.phase("publish"):
            ctx.publish(tables)
    return tables
