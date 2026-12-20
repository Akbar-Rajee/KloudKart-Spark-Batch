"""Storefront events: raw clickstream files to curated.events.

Only built-in Spark functions are used on the rows (no Python UDFs), so all the
work stays in the JVM. The rules are unit-tested on a few hand-made rows in
tests/test_events.py. Each rule names the data finding behind it (F-xx in
docs/data_findings.md).
"""

from __future__ import annotations

import re

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from . import config as C
from . import quality
from .memory_guards import size_to_bytes
from .runs import DataQualityFailure, RunContext
from .scope import files_in_arrival_window, in_scope
from .sources import CONTRACT_BY_KEY, SourceFile

# One set of event names for both platforms (F-01). Anything else is quarantined.
EVENT_TYPE_MAP = {
    "legacy": {"page_view": "view", "search": "search", "cart_add": "cart_add",
               "wishlist": "wishlist", "purchase": "purchase"},
    "platform": {"view": "view", "search": "search", "add_to_cart": "cart_add",
                 "wishlist": "wishlist", "purchase": "purchase"},
}

# The columns that make up an event's content. Two copies of one event_id must
# agree on all of them.
EVENT_PAYLOAD = ("event_ts", "event_type", "session_id", "customer_id", "product_id",
                 "price_ghs", "device", "city", "referrer", "order_id")

_RELATIVE = re.compile(r"((?:clickstream|orders)/[^/]+(?:/month=\d{2})?/[^/]+)$")


def relative_path(path: str) -> str:
    """'clickstream/ingest_date=2025-11-03/part-00000.parquet' from a full path.

    Shorter than the full path on every one of ~100 M rows, and the same
    whichever folder the history is mounted in.
    """
    m = _RELATIVE.search(path)
    return m.group(1) if m else path


def _map(d: dict[str, str]) -> Column:
    return F.create_map(*[F.lit(x) for kv in d.items() for x in kv])


def file_attributes(spark: SparkSession, files: list[SourceFile]) -> DataFrame:
    """One row per raw file: its URI as Spark reports it, its relative path,
    its arrival folder and its place in arrival order.

    This small table is broadcast and joined to every row on
    _metadata.file_path. That is cheaper than running regular expressions over
    a long path on ~100 M rows. file_seq numbers the files in arrival order
    (arrival folder, then file name); de-duplication uses it to choose which
    copy to keep.
    """
    return spark.createDataFrame(
        [(f.path if f.path.startswith("file:") else "file:" + f.path,
          relative_path(f.path), f.partition, i)
         for i, f in enumerate(files_in_arrival_order(files))],
        "_file_uri string, source_file string, arrival_partition string, file_seq int")


def files_in_arrival_order(files: list[SourceFile]) -> list[SourceFile]:
    """The files in file_seq order: arrival folder, then relative path."""
    return sorted(files, key=lambda f: (f.partition, relative_path(f.path), f.path))


def read_raw(spark: SparkSession, files: list[SourceFile], attrs: DataFrame) -> list[tuple]:
    """Read each contract's files with its explicit schema, with file lineage
    joined on. Returns (contract, DataFrame) pairs for the contracts present."""
    out = []
    for key in sorted({f.contract for f in files}):
        contract = CONTRACT_BY_KEY[key]
        paths = [f.path for f in files if f.contract == key]
        df = (spark.read.schema(contract.spark).parquet(*paths)
              .join(F.broadcast(attrs), F.col("_metadata.file_path") == F.col("_file_uri"), "left")
              .drop("_file_uri"))
        out.append((contract, df))
    return out


def arrival_upper_bound(partition: Column) -> Column:
    """The latest moment a row in this arrival folder can have happened (not included)."""
    is_day = F.length(partition) == C.DAILY_FOLDER_LEN
    day_end = F.date_add(F.to_date(partition), 1)
    month_end = F.add_months(F.to_date(F.concat(partition, F.lit("-01"))), 1)
    return F.when(is_day, day_end).otherwise(month_end).cast("timestamp")


def read_events(spark: SparkSession, files: list[SourceFile],
                all_files: list[SourceFile] | None = None) -> DataFrame:
    """Every raw event in one shape, before validation.

    The two platforms differ in timestamp type, price unit, the marker for an
    anonymous shopper, and event names (F-01, F-02).

    `all_files` is the run's whole file list when `files` is only part of it,
    so file_seq numbers stay the same as in the full scan.
    """
    attrs = file_attributes(spark, all_files or files)
    parts = []
    for contract, raw in read_raw(spark, files, attrs):
        if contract.version == "legacy":
            price = F.round(F.col("price_ghs"), 2).cast("decimal(12,2)")
            customer = F.col("customer_id")                       # NULL = anonymous
            app_version = F.lit(None).cast("string")
        else:
            price = (F.col("price_pesewas").cast("decimal(18,0)") / 100).cast("decimal(12,2)")
            customer = F.when(F.col("customer_id") != 0, F.col("customer_id"))   # 0 = anonymous
            app_version = F.col("app_version")
        parts.append(raw.select(
            F.col("event_id"),
            # Legacy timestamps are naive local time. Ghana is UTC+0 all year and
            # the session time zone is UTC, so this cast changes nothing (D-5).
            F.col("event_ts").cast("timestamp").alias("event_ts"),
            _map(EVENT_TYPE_MAP[contract.version])[F.col("event_type")].alias("event_type"),
            F.col("session_id"),
            customer.alias("customer_id"),
            F.col("product_id"),
            price.alias("price_ghs"),
            F.col("device"), F.col("city"), F.col("referrer"), F.col("order_id"),
            app_version.alias("app_version"),
            F.lit(contract.version).alias("source_system"),
            F.col("event_type").alias("source_event_type"),
            F.col("arrival_partition"),
            F.col("source_file"),
            F.col("file_seq"),
        ))
    if not parts:
        raise DataQualityFailure("no clickstream files for this scope: nothing to process")
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def add_reject_reason(df: DataFrame, products: DataFrame) -> DataFrame:
    """Adds `category` from the catalogue and `reject_reason` (NULL = keep).

    The first rule that fails wins. The rules are cheap checks on one row, so
    they run inside the scan. The catalogue join is a broadcast.
    """
    cat = F.broadcast(products.select("product_id", F.col("category").alias("_cat"),
                                      F.lit(True).alias("_known")))
    j = df.join(cat, "product_id", "left")
    reason = (
        F.when(F.col("arrival_partition").isNull(), "unknown_source_file")
        .when(F.col("event_id").isNull(), "missing_event_id")
        .when(F.col("event_ts").isNull(), "missing_event_ts")
        .when(F.col("event_type").isNull(), "unknown_event_type")
        .when(F.col("event_ts") < F.lit(C.EARLIEST_PLAUSIBLE).cast("timestamp"), "before_history")
        .when(F.col("event_ts") >= arrival_upper_bound(F.col("arrival_partition")),
              "event_after_its_arrival")
        .when((F.col("event_type") != "search") & F.col("product_id").isNull(), "missing_product")
        .when(F.col("product_id").isNotNull() & F.col("_known").isNull(), "unknown_product")
        .when((F.col("event_type") == "purchase") & F.col("order_id").isNull(),
              "purchase_without_order")
        .when(F.col("price_ghs") < 0, "negative_price")
    )
    return (j.withColumn("category", F.col("_cat"))
             .withColumn("reject_reason", reason)
             .drop("_cat", "_known"))


def _stop_on_conflict(conflict: Column, event_id: Column) -> Column:
    """True, or stop the job if two copies of one event differ.

    Two copies with the same event_id but different content would mean the id
    cannot be trusted as a key. That is never settled by picking one. The check
    sits inside a filter so the optimiser cannot remove it.
    """
    return F.when(conflict, F.raise_error(F.concat(
        F.lit("conflicting duplicate: event_id "), event_id,
        F.lit(" arrived more than once with different content")))).otherwise(F.lit(True))


def dedupe_key(mode: str) -> Column:
    """The key duplicates are found by: the event id, or its 64-bit hash.

    "hash" shuffles 8 bytes a row instead of the id string. Two different ids
    with the same hash (odds about 1 in 3,000 per full history) would look like
    copies with different content, and the conflict check stops the run: a
    false alarm, never a wrong result.
    """
    return F.xxhash64("event_id") if mode == "hash" else F.col("event_id")


def scan_event_keys(checked: DataFrame, scope_cond: Column, key_mode: str = "id") -> DataFrame:
    """One pass over the raw events that does two jobs.

    It returns one row per accounting group (_acct = 1) and one per duplicated
    event id (_acct = 0):

      accounting   rows per (period_month, reject_reason): every raw row, to
                   compare with the footers and reconcile;
      duplicates   valid, in-scope event ids seen more than once, the file_seq
                   of the copy to keep, and how many copies came.

    Both come out of one aggregate with two grouping sets, so the raw files are
    decoded once instead of twice. Only narrow columns cross the shuffle
    (event id, file number, month, reason).

    No content hash here: hashing every row's content forced Spark to decode
    all the wide text columns (session, city, device, referrer) of every row,
    only to compare the few that are duplicated. check_copies_agree does that
    comparison on the files that hold a copy of a duplicated id. The result is
    small, so callers should checkpoint it once and split it.
    """
    key = F.when(F.col("reject_reason").isNull() & scope_cond, dedupe_key(key_mode))
    # Days between a valid row's event and its daily arrival folder, over every
    # row read (all months, not only the scope): a month run can then see a
    # late arrival that belongs to a month it does not rebuild.
    late = F.when(F.col("reject_reason").isNull() & (F.length("arrival_partition") == C.DAILY_FOLDER_LEN),
                  F.datediff(F.to_date("arrival_partition"), F.to_date("event_ts")))
    narrow = checked.select(key.alias("k_id"), "file_seq", "period_month", "reject_reason",
                            late.alias("_late"))
    return (narrow.groupingSets([["k_id"], ["period_month", "reject_reason"]],
                                "k_id", "period_month", "reject_reason")
            .agg(F.grouping("k_id").alias("_acct"),
                 F.count(F.lit(1)).alias("n"),
                 F.min("file_seq").alias("keep_seq"),
                 F.max("file_seq").alias("last_seq"),
                 F.max("_late").alias("max_days_late"))
            .filter((F.col("_acct") == 1) | (F.col("k_id").isNotNull() & (F.col("n") > 1))))


def split_event_keys(scanned: DataFrame) -> tuple[list[dict], DataFrame]:
    """(row counts as dicts, duplicates DataFrame) from scan_event_keys' output."""
    counts = [{"period_month": r["period_month"], "reject_reason": r["reject_reason"],
               "count": r["n"], "max_days_late": r["max_days_late"]}
              for r in scanned.filter("_acct = 1").collect()]
    dups = scanned.filter("_acct = 0").select(
        F.col("k_id").alias("dedupe_key"), "keep_seq",
        F.col("n").cast("int").alias("copies_received"), "last_seq")
    return counts, dups


def drop_duplicates(valid: DataFrame, dups: DataFrame, key_mode: str = "id") -> DataFrame:
    """Keep every event that arrived once, and the first-arriving copy of the rest (F-04).

    "First" means earliest arrival folder, then file name. That choice is
    fixed, so a one-month reprocess keeps exactly the row a full rebuild keeps.
    copies_received records how many copies came; the reconciliation counts
    removed duplicates from it.
    """
    j = valid.withColumn("dedupe_key", dedupe_key(key_mode)).join(
        F.broadcast(dups.select("dedupe_key", "keep_seq", "copies_received")),
        "dedupe_key", "left")
    return (j.filter(F.col("keep_seq").isNull() | (F.col("file_seq") == F.col("keep_seq")))
             .withColumn("copies_received", F.coalesce("copies_received", F.lit(1)))
             .drop("keep_seq", "dedupe_key"))


DUPLICATE_REASON = "duplicate_event_copy"
# With three or more copies of one id, a middle copy can be in any file, so a
# one-month run must read every file rather than only the first and last copies.
COPIES_WITH_A_MIDDLE = 3


def files_holding_copies(files: list[SourceFile], dups: DataFrame) -> list[SourceFile]:
    """The raw files that hold any copy of a duplicated event id.

    With two copies of an id, the kept one is in file keep_seq and the dropped
    one in file last_seq, so only those files are read again (for the history,
    a few dozen files out of ~9,000). If any id arrived three or more times, a
    middle copy can sit in any file, so every file is read: slower, never
    incomplete.
    """
    most, keep, last = dups.agg(F.max("copies_received"), F.collect_set("keep_seq"),
                                F.collect_set("last_seq")).first()
    ordered = files_in_arrival_order(files)
    if not most:
        return []
    if most >= COPIES_WITH_A_MIDDLE:   # a middle copy can sit in any file
        return ordered
    return [ordered[i] for i in sorted(set(keep) | set(last))]


def check_copies_agree(rows: DataFrame, dups: DataFrame, key_mode: str = "id") -> DataFrame:
    """Stops the job if two copies of a duplicated event id differ in content.

    `rows` are the valid, in-scope rows of the files that hold the copies
    (files_holding_copies). Only rows whose id is duplicated are hashed, so
    this costs a few files' worth of work instead of a hash of every row.
    Returns one row per duplicated id; call count() to run the check.
    """
    d = F.broadcast(dups.select("dedupe_key"))
    return (rows.withColumn("dedupe_key", dedupe_key(key_mode)).join(d, "dedupe_key")
                .groupBy("dedupe_key")
                .agg(F.min(F.xxhash64(*EVENT_PAYLOAD)).alias("_h1"),
                     F.max(F.xxhash64(*EVENT_PAYLOAD)).alias("_h2"),
                     F.first("event_id").alias("_id"))
                .filter(_stop_on_conflict(F.col("_h1") != F.col("_h2"), F.col("_id"))))


def duplicate_copies(rows: DataFrame, dups: DataFrame, key_mode: str = "id") -> DataFrame:
    """The copies drop_duplicates leaves out (F-04), for the quarantine.

    Nothing is thrown away: every dropped copy is kept as evidence with the
    reason `duplicate_event_copy`, how many copies came, and (when `dups`
    carries it) the file of the copy that was kept. The reconciliation checks
    that their number equals the duplicates removed.
    """
    extra = ["kept_source_file"] if "kept_source_file" in dups.columns else []
    d = F.broadcast(dups.select("dedupe_key", "keep_seq", "copies_received", *extra))
    return (rows.withColumn("dedupe_key", dedupe_key(key_mode)).join(d, "dedupe_key")
                .filter(F.col("file_seq") != F.col("keep_seq"))
                .withColumn("reject_reason", F.lit(DUPLICATE_REASON))
                .drop("keep_seq", "dedupe_key"))


def drop_duplicates_window(df: DataFrame) -> DataFrame:
    """The first design: a window over full rows. Gives the same rows as
    scan_event_keys + drop_duplicates, but shuffles and spills far more.

    Only used for the before/after tuning measurement (--conf spark.kk.dedupe=window).
    """
    w = Window.partitionBy("event_id")
    content_hash = F.xxhash64(*EVENT_PAYLOAD)
    return (df
            .withColumn("_h", content_hash)
            .withColumn("copies_received", F.count(F.lit(1)).over(w).cast("int"))
            .withColumn("_conflict", F.min("_h").over(w) != F.max("_h").over(w))
            .withColumn("_rn", F.row_number().over(w.orderBy("arrival_partition", "source_file")))
            .filter((F.col("_rn") == 1) & _stop_on_conflict(F.col("_conflict"), F.col("event_id")))
            .drop("_h", "_rn", "_conflict"))


def finalise(df: DataFrame, run_id: str) -> DataFrame:
    """The curated column order (must match tables.py)."""
    return df.select(
        "event_id", "event_ts", F.to_date("event_ts").alias("event_date"), "event_type",
        "session_id", "customer_id", "product_id", "category", "price_ghs",
        "device", "city", "referrer", "order_id", "app_version",
        "source_system", "source_event_type", "arrival_partition", "source_file",
        "copies_received", F.lit(run_id).alias("ingest_run_id"),
    )


def with_period_month(df: DataFrame) -> DataFrame:
    """The month a row belongs to: its event month, or its arrival month if it has no time."""
    return df.withColumn("period_month", F.coalesce(
        F.date_format("event_ts", "yyyy-MM"), F.substring("arrival_partition", 1, 7)))


ADVISORY_SIZE = "spark.sql.adaptive.advisoryPartitionSizeInBytes"


def _materialise(df: DataFrame) -> DataFrame:
    """Compute a persisted DataFrame now, so later actions read the stored copy."""
    df.count()
    return df


def _with_partition_size(spark: SparkSession, size: str, action):
    """Runs `action` with a different post-shuffle partition size, then restores it.

    The key scan shuffles only narrow columns (~0.55 GB for the history), but
    aggregates ~108 M almost unique keys. Merged to the session's 32 MB, that
    is a few tasks whose hash maps outgrow memory and spill; 8 MB keeps enough
    tasks that none does.
    """
    before = spark.conf.get(ADVISORY_SIZE)
    spark.conf.set(ADVISORY_SIZE, size)
    try:
        return action()
    finally:
        spark.conf.set(ADVISORY_SIZE, before)


def _dedupe_keyed(spark: SparkSession, ctx: RunContext, checked: DataFrame, valid: DataFrame,
                  files: list[SourceFile], products: DataFrame, scope_cond):
    """Key-scan deduplication: return counts, deduped rows, dropped copies and the scan."""
    dropped = None
    # The small result is persisted, so neither the collect below nor the
    # broadcast join in the write reads the raw files again. persist, not
    # localCheckpoint: a lost piece is recomputed instead of failing the job.
    key_mode = spark.conf.get("spark.kk.dedupe_key", "id")
    ctx.facts["dedupe_key"] = key_mode
    scanned = _with_partition_size(
        spark, spark.conf.get("spark.kk.key_scan_partition_bytes", "8m"),
        lambda: _materialise(scan_event_keys(checked, scope_cond, key_mode)
                             .persist(StorageLevel.MEMORY_AND_DISK)))
    counts, dups = split_event_keys(scanned)
    ctx.facts["duplicated_event_ids"] = dups.count()
    deduped = drop_duplicates(valid, dups, key_mode)
    dup_files = files_holding_copies(files, dups)
    ctx.facts["files_holding_copies"] = len(dup_files)
    ctx.facts["files_holding_copies_sample"] = [relative_path(f.path) for f in dup_files][:50]
    if dup_files:
        kept = file_attributes(spark, files).select(
            F.col("file_seq").alias("keep_seq"), F.col("source_file").alias("kept_source_file"))
        copies = with_period_month(add_reject_reason(
            read_events(spark, dup_files, all_files=files), products)).filter(
                scope_cond & F.col("reject_reason").isNull())
        # Before anything is written: a duplicated id whose copies differ stops the run.
        ctx.facts["duplicate_copies_compared"] = check_copies_agree(copies, dups, key_mode).count()
        dropped = duplicate_copies(copies, dups.join(F.broadcast(kept), "keep_seq"), key_mode)
    return counts, deduped, dropped, scanned


def _check_rows_accounted(ctx: RunContext, counts: list[dict], files: list[SourceFile]) -> None:
    """Stop before writing if rows arrived too late or cannot be matched to a file."""
    # A month run reads ARRIVAL_LATENESS_DAYS of later arrivals and no more.
    # Rows that came later than that, for any month, would be missing from that
    # month's own run: stop before anything is written. (The window strategy
    # is a tuning benchmark and does not carry the figure.)
    late = max((r.get("max_days_late") or 0 for r in counts), default=0)
    ctx.facts["events_max_days_late_read"] = late
    if late > C.ARRIVAL_LATENESS_DAYS:
        raise quality.DataQualityFailure(
            f"clickstream: events arrived up to {late} days after they happened, more than "
            f"the {C.ARRIVAL_LATENESS_DAYS} days a one-month run reads. A month run would "
            "miss them: run a full rebuild, and widen ARRIVAL_LATENESS_DAYS if this is the "
            "new normal. Nothing was written.")

    # Every row read is accounted for before anything is written.
    unmatched = sum(r["count"] for r in counts if r["reject_reason"] == "unknown_source_file")
    if unmatched:
        raise quality.DataQualityFailure(
            f"clickstream: {unmatched:,} rows could not be matched to the checked file list "
            "(did the file URI format change?). Nothing was written.")
    ctx.facts["events_raw_rows_read"] = quality.check_rows_read("clickstream", counts, files)


def build(spark: SparkSession, ctx: RunContext, files: list[SourceFile],
          products: DataFrame, scope: str | None) -> None:
    """Raw clickstream to curated events, for the scope, on the staging branch.

    The raw files are read twice, each time with only the columns needed:
      1. one narrow aggregate: row counts and duplicate keys together;
      2. the curated write, with one full-width shuffle so Iceberg can group
         rows by month. Hash distribution, not range: a range shuffle samples
         its input first, which means two more full scans.
    Then only the few files that hold a copy of a duplicated id are read once
    more: to check that the copies agree, and so the dropped copies go to the
    quarantine as evidence instead of being lost.
    """
    s = ctx.s
    files = files_in_arrival_window(files, scope)
    ctx.facts["event_files_read"] = len(files)
    checked = with_period_month(add_reject_reason(read_events(spark, files), products))
    # The checked rows are not kept between the key scan and the write:
    # persisting them to disk made the events phase 39 % slower on the 25 %
    # copy (296 s against 213 s), because reading the stored rows back costs
    # more than decoding the raw Parquet again (runtime report section 3d).
    scope_cond = F.lit(True) if scope is None else F.col("period_month") == scope
    rows_in_scope = checked.filter(scope_cond)
    valid = rows_in_scope.filter("reject_reason IS NULL")

    strategy = spark.conf.get("spark.kk.dedupe", "keyed")
    ctx.facts["dedupe_strategy"] = strategy
    dropped = None   # duplicate copies left out of the curated table, for the quarantine
    scanned = None
    if strategy == "window":
        # Tuning measurement only (bench tables): dropped copies are not kept.
        counts = [r.asDict() for r in
                  checked.groupBy("period_month", "reject_reason").count().collect()]
        deduped = drop_duplicates_window(valid)
    else:
        counts, deduped, dropped, scanned = _dedupe_keyed(
            spark, ctx, checked, valid, files, products, scope_cond)

    _check_rows_accounted(ctx, counts, files)

    writer = ctx.stage(finalise(deduped, ctx.run_id), s.table("events"))
    if scope is not None:
        # One month is one partition, and Iceberg's hash distribution sends a
        # partition to one task: the month's write ran on 1 of 4 cores (24 s).
        # An advisory size lets Spark split it over several tasks, each
        # writing a file of about that size.
        size = spark.conf.get("spark.kk.month_write_partition_bytes", "64m")
        ctx.facts["month_write_partition_bytes"] = size
        if size != "off":
            writer = writer.option("advisory-partition-size", str(size_to_bytes(size)))
    writer.overwrite(in_scope("event_ts", scope))

    rejected = [r for r in counts
                if r["reject_reason"] and (scope is None or r["period_month"] == scope)]
    # Rejected rows only when the scan found some: reading them means another
    # full pass over the raw files (~100 s for the history), for nothing when
    # there are none. Dropped copies come from the few files that hold them.
    to_quarantine = rows_in_scope.filter("reject_reason IS NOT NULL")
    if dropped is not None:
        to_quarantine = (to_quarantine.unionByName(dropped, allowMissingColumns=True)
                         if rejected else dropped)
    quality.write_quarantine(ctx, "clickstream", to_quarantine.drop("file_seq"),
                             scope, has_rows=bool(rejected) or dropped is not None)
    quality.record_raw_counts(ctx, "clickstream", counts, scope)
    if scanned is not None:
        scanned.unpersist()   # kept only for this phase; the later phases need the memory
