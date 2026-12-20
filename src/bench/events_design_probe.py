"""Where the events phase spends its time, and simpler designs measured against it.

Runtime report section 3d. Run inside the Spark container on a scaled copy:

    spark-submit src/bench/events_design_probe.py costs  [--data scale_0.25]
    spark-submit src/bench/events_design_probe.py designs [--data scale_0.25] [S0 S1 ...]

costs    times each part of the narrow key scan on its own (noop writes, best
         of two): the read, the reject rules, the month label, the arrival
         bound, the catalogue join, the file-path join, the full aggregate.
designs  builds the curated events with each design into a throw-away Iceberg
         table (lake.bench_probe.*, dropped afterwards) and prints the write
         time, row count and distinct ids, so a design that keeps the wrong
         rows shows at once:
           S0 no de-duplication (the floor; wrong result)
           S1 dropDuplicates (keeps an arbitrary copy)
           S2 one pass, min_by(struct, file_seq) per id
           S3 the production design: narrow key scan, then anti-join
           S4 one pass, min(struct(file_seq, ...)) per id
           S5 narrow min(file_seq) per id, then a semi-join

Nothing here reads or writes the production tables or the raw files' folders.
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import DataFrame  # noqa: E402  (needs the path above)
from pyspark.sql import functions as F  # noqa: E402  (needs the path above)

from kloudkart import config as C  # noqa: E402  (needs the path above)
from kloudkart import events, sources, tables  # noqa: E402  (needs the path above)
from kloudkart.session import build_session  # noqa: E402  (needs the path above)

DATA_ROOT = C.ROOT / "data"
PROBE_NS = "lake.bench_probe"
DESIGNS = ("S0", "S1", "S2", "S3", "S4", "S5")


def timed_noop(name: str, df: DataFrame, reps: int = 2) -> None:
    """Best of `reps` full evaluations that write nothing (noop sink)."""
    times = []
    for _ in range(reps):
        start = time.time()
        df.write.format("noop").mode("overwrite").save()
        times.append(time.time() - start)
    runs = ", ".join(f"{t:.1f}" for t in times)
    print(f"{name}: {min(times):.1f}s (runs {runs})", flush=True)


def costs(spark, files, products) -> None:
    raw = events.read_events(spark, files)
    checked = events.add_reject_reason(raw, products)
    ts = F.col("event_ts")
    timed_noop("narrow columns, no checks",
               raw.select("event_id", "file_seq", "event_ts", "arrival_partition"))
    timed_noop("+ reject rules", checked.select("event_id", "file_seq", "reject_reason"))
    timed_noop("+ month label", events.with_period_month(checked)
               .select("event_id", "file_seq", "reject_reason", "period_month"))
    timed_noop("arrival bound alone", raw.select(
        "event_id", (ts >= events.arrival_upper_bound(F.col("arrival_partition"))).alias("x")))
    timed_noop("month label alone, date_format",
               raw.select("event_id", F.date_format(ts, "yyyy-MM").alias("m")))
    timed_noop("month label alone, year*100+month",
               raw.select("event_id", (F.year(ts) * 100 + F.month(ts)).alias("m")))
    timed_noop("catalogue join alone", raw.join(
        F.broadcast(products.select("product_id")), "product_id", "left").select("event_id"))
    attrs = events.file_attributes(spark, files)
    for key in sorted({f.contract for f in files}):
        contract = sources.CONTRACT_BY_KEY[key]
        paths = [f.path for f in files if f.contract == key]
        one = spark.read.schema(contract.spark).parquet(*paths)
        timed_noop(f"{key}: event_id only", one.select("event_id"))
        timed_noop(f"{key}: + file-path join", one.join(
            F.broadcast(attrs), F.col("_metadata.file_path") == F.col("_file_uri"), "left")
            .select("event_id", "file_seq"))
    timed_noop("full key scan aggregate",
               events.scan_event_keys(events.with_period_month(checked), F.lit(True)), reps=1)


def write_probe(spark, name: str, df: DataFrame) -> None:
    """Write the design's output to a throw-away table partitioned like production."""
    props = ", ".join(f"'{k}'='{v}'" for k, v in tables.COMMON_PROPS.items()
                      if not k.startswith("write.wap"))
    table = f"{PROBE_NS}.{name}"
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"CREATE TABLE {table} (event_id string, event_ts timestamp, file_seq int, "
              f"session_id string, city string) USING iceberg "
              f"PARTITIONED BY (months(event_ts)) TBLPROPERTIES ({props})")
    start = time.time()
    df.select("event_id", "event_ts", "file_seq", "session_id", "city").writeTo(table).append()
    seconds = time.time() - start
    written = spark.table(table)
    print(f"{name}: {seconds:.1f}s rows={written.count():,} "
          f"distinct_ids={written.select('event_id').distinct().count():,}", flush=True)
    spark.sql(f"DROP TABLE {table} PURGE")


def designs(spark, files, products, which: list[str]) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {PROBE_NS}")

    def checked():
        return events.with_period_month(
            events.add_reject_reason(events.read_events(spark, files), products))

    for design in which:
        valid = checked().filter("reject_reason IS NULL")
        rest = [c for c in valid.columns if c not in ("event_id", "file_seq")]
        if design == "S0":
            write_probe(spark, "s0_no_dedupe", valid)
        elif design == "S1":
            write_probe(spark, "s1_drop_duplicates", valid.dropDuplicates(["event_id"]))
        elif design == "S2":
            kept = valid.groupBy("event_id").agg(
                F.min_by(F.struct("file_seq", *rest), F.col("file_seq")).alias("r"))
            write_probe(spark, "s2_min_by", kept.select("event_id", "r.*"))
        elif design == "S3":
            # Timed from the write only; the key scan runs first (see "costs").
            scanned = events.scan_event_keys(checked(), F.lit(True)).localCheckpoint(eager=True)
            _, dups = events.split_event_keys(scanned)
            write_probe(spark, "s3_current_keyed", events.drop_duplicates(valid, dups))
        elif design == "S4":
            kept = valid.groupBy("event_id").agg(F.min(F.struct("file_seq", *rest)).alias("r"))
            write_probe(spark, "s4_min_struct", kept.select("event_id", "r.*"))
        elif design == "S5":
            first = valid.groupBy("event_id").agg(F.min("file_seq").alias("file_seq"))
            write_probe(spark, "s5_min_seq_join",
                        valid.join(first, ["event_id", "file_seq"], "left_semi"))


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("mode", choices=("costs", "designs"))
    ap.add_argument("designs", nargs="*", choices=DESIGNS, default=None)
    ap.add_argument("--data", default="scale_0.25")
    args = ap.parse_args()
    root = Path(DATA_ROOT) / args.data
    spark = build_session(f"events-design-probe-{args.mode}")
    files = sources.discover(root / "clickstream", "clickstream")
    products = spark.read.schema(sources.PRODUCTS).parquet(str(root / "reference/products.parquet"))
    if args.mode == "costs":
        costs(spark, files, products)
    else:
        designs(spark, files, products, args.designs or list(DESIGNS))


if __name__ == "__main__":
    main()
