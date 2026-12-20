"""File layout tests: what partitioning, file size, compression and sort order
do to query time and bytes read.

    python kk.py layout       about 15 min, needs about 4 GB free, cleans up after itself

Every variant holds the same data: the curated events of the last
SAMPLE_MONTHS months (platform era, about 30 % of all events), copied into
throw-away Iceberg tables in namespace `lake.bench`. The namespace and its
files are dropped at the end. One more baseline is not a copy at all: the raw
platform exports for the same months, read as they arrived (thousands of
small micro-batch files).

Three queries, each the shape of a real question:

    adwoa_90d   last 90 days, views/carts/purchases by day and category
    promo_2h    one category, one two-hour window (a flash sale)
    full_scan   events by type over the whole sample

Each query runs once to warm up, then REPEATS times. The report has the median
time and, from the Spark REST API, the bytes and files the scan really read.
Results: evidence/layout/layout_experiments.json and .md
"""

from __future__ import annotations

import datetime as dt
import statistics
import time

from pyspark.sql import functions as F

from kloudkart import config as C
from kloudkart import sources
from kloudkart.files import write_json_atomic, write_text_atomic
from kloudkart.runs import InputNotFound
from kloudkart.session import build_session

from .spark_ui import group_jobs, rest, use_app

SAMPLE_MONTHS = 6
REPEATS = 3
NS = "lake.bench"

# name -> (partition clause, ordered-by clause or None, codec, target file MB, description)
VARIANTS = {
    "months_zstd_sorted_128mb": ("PARTITIONED BY (months(event_ts))",
                                 "event_date, category, event_type", "zstd", 128,
                                 "production v1 layout"),
    "days_zstd_sorted_128mb": ("PARTITIONED BY (days(event_ts))",
                               "event_date, category, event_type", "zstd", 128,
                               "daily partitions (migration M001, recent data)"),
    "unpartitioned_zstd_sorted_128mb": ("", "event_date, category, event_type", "zstd", 128,
                                        "no partitioning, sorted"),
    "months_zstd_unsorted_128mb": ("PARTITIONED BY (months(event_ts))", None, "zstd", 128,
                                   "no sort order within files"),
    "months_snappy_sorted_128mb": ("PARTITIONED BY (months(event_ts))",
                                   "event_date, category, event_type", "snappy", 128,
                                   "snappy instead of zstd"),
    "months_gzip_sorted_128mb": ("PARTITIONED BY (months(event_ts))",
                                 "event_date, category, event_type", "gzip", 128,
                                 "gzip instead of zstd"),
    "days_zstd_unsorted_8mb": ("PARTITIONED BY (days(event_ts))", None, "zstd", 8,
                               "many small files (what un-compacted daily writes leave)"),
}



MACHINE = ("Machine: Spark container 4 CPU / 6 GB (4 GB heap), Spark 4.1.2 `local[4]`; "
           "host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2).")

def scan_stats(app_id: str, group: str) -> dict:
    """Bytes and files read by every job in a job group (from the live UI API)."""
    jobs = group_jobs(app_id, group)
    stage_ids = {s for j in jobs for s in j["stageIds"]}
    stages = [s for s in rest(f"/applications/{app_id}/stages") if s["stageId"] in stage_ids]
    sql = [q for q in rest(f"/applications/{app_id}/sql?details=true&length=1000000")
           if set(q.get("successJobIds", [])) & {j["jobId"] for j in jobs}]
    # Iceberg scans report their own metrics (Spark's task input metrics stay
    # near 0 for them). Plain Parquet scans report Spark's file-source metrics.
    wanted = {"number of result data files": "files_read",
              "number of skipped data files": "files_skipped",
              "total data file size (bytes)": "bytes_in_files_read",
              "number of files read": "files_read",
              "size of files read": "bytes_in_files_read",
              "number of output rows": "rows_out_of_scan"}
    out = dict.fromkeys(wanted.values(), 0)
    for q in sql:
        for node in q.get("nodes", []):
            if "Scan" not in node["nodeName"] or "lake.curated" in node["nodeName"]:
                continue        # the products lookup is not part of the layout under test
            for m in node.get("metrics", []):
                if m["name"] in wanted:
                    out[wanted[m["name"]]] += _metric_value(m["value"])
    out["tasks"] = sum(s["numTasks"] for s in stages)
    return out


def _metric_value(v: str) -> int:
    """'1,234', '12.3 MiB' or 'total (min, med, max)\n12.3 MiB (...)' -> int."""
    first = str(v).strip().splitlines()[-1] if "total" in str(v) else str(v).strip()
    num, *unit = first.replace(",", "").split()[:2]
    mult = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3}.get(unit[0] if unit else "B", 1)
    try:
        return int(float(num) * mult)
    except ValueError:
        return 0


def table_shape(spark, t: str) -> dict:
    r = spark.sql(f"SELECT count(*) n, sum(file_size_in_bytes) b, avg(file_size_in_bytes) a "
                  f"FROM {t}.files").first()
    return {"data_files": r["n"], "bytes": int(r["b"] or 0), "avg_file_mb": round((r["a"] or 0) / 1e6, 1)}


def run_variants(spark, s, sample, measure, report: dict) -> None:
    """Write the sample into each layout variant table in turn and measure it."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
    try:
        for name, (part, order, codec, mb, desc) in VARIANTS.items():
            t = f"{NS}.{name}"
            spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
            spark.sql(f"""CREATE TABLE {t} USING iceberg {part}
                TBLPROPERTIES ('format-version'='2',
                  'write.parquet.compression-codec'='{codec}',
                  'write.target-file-size-bytes'='{mb * 1024 * 1024}',
                  'write.distribution-mode'='{'range' if order else 'hash'}')
                AS SELECT * FROM {s.table('events')} WHERE false""")
            if order:
                spark.sql(f"ALTER TABLE {t} WRITE ORDERED BY {order}")
            spark.sparkContext.setJobGroup(f"write:{name}", "write", True)
            t0 = time.time()
            sample.writeTo(t).append()
            write_s = round(time.time() - t0, 1)
            shape = table_shape(spark, t)
            print(f"{name}: wrote {shape} in {write_s}s", flush=True)
            report["variants"][name] = {"description": desc, "shape": shape,
                                        "write_s": write_s,
                                        "queries": measure(name, spark.table(t))}
            spark.sql(f"DROP TABLE {t} PURGE")    # one copy on disk at a time
    finally:
        for name in VARIANTS:
            spark.sql(f"DROP TABLE IF EXISTS {NS}.{name} PURGE")
        spark.sql(f"DROP NAMESPACE IF EXISTS {NS}")


def markdown_lines(report: dict) -> list[str]:
    """Render the layout report as a Markdown table."""
    lines = [MACHINE, "",
             "| variant | files | size MB | avg file MB | write s | "
             + " | ".join(f"{q}: s / MB in files read / files / M rows scanned" for q in ("adwoa_90d", "promo_2h", "full_scan"))
             + " |", "|---" * 8 + "|"]
    for name, v in report["variants"].items():
        sh, qs = v["shape"], v["queries"]
        lines.append(
            f"| {name} | {sh['data_files']:,} | {sh['bytes'] / 1e6:,.0f} | "
            f"{sh.get('avg_file_mb', round(sh['bytes'] / max(sh['data_files'], 1) / 1e6, 2))} | "
            f"{v.get('write_s', '-')} | "
            + " | ".join(f"{qs[q]['median_s']} / {qs[q]['bytes_in_files_read'] / 1e6:,.0f} / "
                         f"{qs[q]['files_read']} / {qs[q]['rows_out_of_scan'] / 1e6:,.1f}"
                         for q in ("adwoa_90d", "promo_2h", "full_scan"))
            + " |")
    return lines


def layout(args) -> int:
    s = C.load_settings()
    spark = build_session("kk-layout-experiments", "tuned")
    use_app(spark)
    app_id = spark.sparkContext.applicationId
    out = s.evidence_dir / "layout"
    out.mkdir(parents=True, exist_ok=True)

    events = spark.table(s.table("events"))
    end = events.agg(F.max("event_ts")).first()[0]
    first_month = (end.replace(day=1) - dt.timedelta(days=31 * (SAMPLE_MONTHS - 1))) \
        .replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    sample = events.filter(F.col("event_ts") >= F.lit(first_month))
    q_end = end.replace(hour=0, minute=0, second=0, microsecond=0)
    q90 = q_end - dt.timedelta(days=90)
    promo = spark.table(s.table("promotions")).filter(
        (F.col("starts_at") >= F.lit(first_month)) & (F.col("category") != "ALL")) \
        .orderBy("starts_at").first()

    def queries(df):
        return {
            "adwoa_90d": lambda: df.filter(F.col("event_ts") >= F.lit(q90))
            .groupBy(F.to_date("event_ts").alias("d"), "category")
            .agg(F.sum((F.col("event_type") == "view").cast("long")),
                 F.sum((F.col("event_type") == "cart_add").cast("long")),
                 F.sum((F.col("event_type") == "purchase").cast("long"))).collect(),
            "promo_2h": lambda: df.filter((F.col("event_ts") >= F.lit(promo["starts_at"]))
                                          & (F.col("event_ts") < F.lit(promo["ends_at"]))
                                          & (F.col("category") == promo["category"]))
            .groupBy("event_type").count().collect(),
            "full_scan": lambda: df.groupBy("event_type").count().collect(),
        }

    def measure(label: str, df) -> dict:
        res = {}
        for qn, q in queries(df).items():
            spark.sparkContext.setJobGroup(f"warm:{label}:{qn}", "warm-up", True)
            q()
            times = []
            for i in range(REPEATS):
                g = f"{label}:{qn}:{i}"
                spark.sparkContext.setJobGroup(g, g, True)
                t0 = time.time()
                q()
                times.append(time.time() - t0)
            res[qn] = {"median_s": round(statistics.median(times), 2),
                       "runs_s": [round(t, 2) for t in times], **scan_stats(app_id, g)}
            r = res[qn]
            print(f"  {label:34s} {qn:10s} {r['median_s']:7.2f}s  "
                  f"{r['bytes_in_files_read'] / 1e6:9.1f} MB in {r['files_read']} files "
                  f"(skipped {r['files_skipped']}), {r['rows_out_of_scan']:,} rows scanned",
                  flush=True)
        return res

    report = {"sample_from": str(first_month), "sample_to": str(end), "q90_from": str(q90),
              "promo": {k: str(promo[k]) for k in ("promo_code", "category", "starts_at",
                                                    "ends_at")},
              "repeats": REPEATS, "variants": {}}

    # Baseline: the raw exports as they arrived (explicit schema, no inference).
    # Only platform files from the sample's arrival folders on, since a reader
    # of the raw exports can at least skip folders by arrival date.
    files = [f for f in sources.discover(s.clickstream_dir, "clickstream")
             if f.contract == "clickstream/platform" and f.partition >= f"{first_month:%Y-%m}"]
    if not files:
        raise InputNotFound("no raw platform files found for the sample period")
    paths = [f.path for f in files]
    raw = (spark.read.schema(sources.CLICKSTREAM_PLATFORM.spark).parquet(*paths)
           .filter(F.col("event_ts") >= F.lit(first_month))
           .join(F.broadcast(spark.table(s.table("products")).select("product_id", "category")),
                 "product_id", "left")
           .withColumn("event_type", F.when(F.col("event_type") == "add_to_cart", "cart_add")
                       .otherwise(F.col("event_type"))))
    report["variants"]["raw_exports"] = {
        "description": "raw platform exports as delivered (micro-batches, snappy)",
        "shape": {"data_files": len(paths), "bytes": sum(f.size_bytes for f in files)},
        "queries": measure("raw_exports", raw)}

    run_variants(spark, s, sample, measure, report)

    write_json_atomic(out / "layout_experiments.json", report)
    lines = markdown_lines(report)
    write_text_atomic(out / "layout_experiments.md", "\n".join(lines) + "\n")
    print("\n".join(lines))
    return 0



def register(sub, common, month_arg) -> None:
    sub.add_parser("layout", help="file layout tests (writes evidence/layout)") \
       .set_defaults(func=layout)
