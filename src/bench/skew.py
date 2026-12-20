"""Uneven work across tasks: what the hot product does to a shuffle, and what fixes it.

    python kk.py skew       about 5 min, reads curated.events, writes no table

One product has 12.7 % of all events (docs/data_findings.md: real popularity,
not an error). Any shuffle keyed on product_id sends all of those rows to one
task. The pipeline never shuffles on it (the catalogue join is a broadcast and
every aggregation over it is partial). This test shows why, on the last
SAMPLE_MONTHS months of curated events:

    smj_no_aqe       sort-merge join on product_id, adaptive execution off
    smj_aqe_skew     the same join, adaptive execution on with skew-join splitting
    broadcast        the catalogue broadcast to every task (what the pipeline does)
    agg_product      events counted by product_id (partial aggregation, no join)

For each variant the report has the wall time and, for the join's reduce stage
(the stage that reads the most shuffle data), the median and maximum task time
and shuffle bytes read per task, from the live UI API. The ratio max/median is
the skew.
Results: evidence/skew/skew_experiments.json and .md
"""

from __future__ import annotations

import datetime as dt
import time

from pyspark.sql import functions as F

from kloudkart import config as C
from kloudkart.files import write_json_atomic, write_text_atomic
from kloudkart.session import build_session

from .spark_ui import group_stages, rest, use_app

SAMPLE_MONTHS = 6
WIDE = ["product_id", "event_id", "event_ts", "event_type", "session_id", "customer_id",
        "price_ghs", "device", "city", "referrer", "order_id", "source_file"]

# Spark's default skew threshold is 256 MB per partition. On a 6-month sample
# the hot product's partition is smaller than that, so the threshold is scaled
# down with the data: a partition counts as skewed at 5x the median and over 16 MB.
SKEW_CONF = {
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "16m",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "16m",
}



MACHINE = ("Machine: Spark container 4 CPU / 6 GB (4 GB heap), Spark 4.1.2 `local[4]`; "
           "host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2).")

def join_stage(app_id: str, stages: list[dict]) -> dict:
    """Task time spread of the stage that reads the most shuffle data (the
    join's reduce side). For variants without a shuffle join, the slowest stage."""
    shuffled = [s for s in stages if s.get("shuffleReadBytes", 0) > 2**20]   # skip the 1-task final sum
    if shuffled:
        stages = [max(shuffled, key=lambda s: s["shuffleReadBytes"])]
    best = None
    for s in stages:
        q = rest(f"/applications/{app_id}/stages/{s['stageId']}/{s['attemptId']}"
                 "/taskSummary?quantiles=0.5,1.0")
        p50, mx = q["executorRunTime"]
        rd = q.get("shuffleReadMetrics", {}).get("readBytes", [0, 0])
        row = {"stage": s["stageId"], "tasks": s["numTasks"], "name": s["name"][:60],
               "task_p50_ms": p50, "task_max_ms": mx,
               "skew_max_over_p50": round(mx / p50, 1) if p50 else None,
               "shuffle_read_p50_mb": round(rd[0] / 2**20, 1),
               "shuffle_read_max_mb": round(rd[1] / 2**20, 1),
               "spill_disk_mb": round(s.get("diskBytesSpilled", 0) / 2**20, 1)}
        if best is None or mx > best["task_max_ms"]:
            best = row
    return best


def skew(args) -> int:
    s = C.load_settings()
    EVENTS, PRODUCTS = s.table("events"), s.table("products")
    spark = build_session("kk-skew-experiments", "tuned")
    use_app(spark)
    app_id = spark.sparkContext.applicationId
    last = spark.table(EVENTS).agg(F.max("event_ts")).first()[0]
    since = dt.datetime(last.year, last.month, 1) - dt.timedelta(days=31 * (SAMPLE_MONTHS - 1))
    since = since.replace(day=1)
    # Full-width rows, as the pipeline's own joins carry them. The shuffle moves
    # every column, so the hot product's partition is as heavy as it really is.
    events = spark.table(EVENTS).filter(F.col("event_ts") >= F.lit(since)).select(*WIDE)
    products = spark.table(PRODUCTS).select("product_id", "list_price_ghs")

    total = events.count()
    hot = (events.groupBy("product_id").count().orderBy(F.desc("count")).first())
    print(f"sample: {total:,} events since {since:%Y-%m-%d}; hottest product "
          f"{hot['product_id']} has {hot['count']:,} ({hot['count'] / total:.1%})")

    def joined(hint):
        p = products.hint(hint) if hint else products
        # Every column is used (via the row width), so none is pruned before the shuffle.
        width = F.length(F.concat_ws("|", *[F.col(c).cast("string") for c in WIDE]))
        return (events.join(p, "product_id")
                .agg(F.count("*").alias("n"), F.sum("list_price_ghs").alias("value"),
                     F.sum(width).alias("bytes")))

    variants = [
        ("smj_no_aqe", lambda: joined("merge"),
         {"spark.sql.adaptive.enabled": "false"}),
        ("smj_aqe_skew", lambda: joined("merge"),
         {"spark.sql.adaptive.enabled": "true", **SKEW_CONF}),
        ("broadcast", lambda: joined("broadcast"),
         {"spark.sql.adaptive.enabled": "true"}),
        ("agg_product", lambda: events.groupBy("product_id").count().agg(F.sum("count")),
         {"spark.sql.adaptive.enabled": "true"}),
    ]
    # Never let the optimiser turn the sort-merge join back into a broadcast.
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")

    results = []
    for name, build, conf in variants:
        saved = {k: spark.conf.get(k, None) for k in conf}
        for k, v in conf.items():
            spark.conf.set(k, v)
        try:
            build().collect()                                   # warm-up
            group = f"skew:{name}"
            spark.sparkContext.setJobGroup(group, group, True)
            t0 = time.time()
            row = build().first()
            secs = round(time.time() - t0, 1)
            spark.sparkContext.setJobGroup("", "", True)
            rows = int(row[0])
            stages_all = group_stages(app_id, group, "complete")
            stage = join_stage(app_id, stages_all)
            results.append({"variant": name, "stages": len(stages_all), "seconds": secs, "rows": rows, **stage,
                            "conf": conf})
            print(f"{name:14s} {secs:6.1f}s  join stage {stage['stage']}: "
                  f"{stage['tasks']} tasks, p50 {stage['task_p50_ms']} ms, "
                  f"max {stage['task_max_ms']} ms (x{stage['skew_max_over_p50']}), "
                  f"shuffle read max {stage['shuffle_read_max_mb']} MB")
        finally:
            for k, v in saved.items():
                spark.conf.unset(k) if v is None else spark.conf.set(k, v)

    out = s.evidence_dir / "skew"
    out.mkdir(parents=True, exist_ok=True)
    meta = {"app_id": app_id, "sample_since": str(since.date()), "events": total,
            "hot_product": hot["product_id"], "hot_share": round(hot["count"] / total, 4),
            "taken_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds")}
    write_json_atomic(out / "skew_experiments.json", {"meta": meta, "results": results})
    lines = [MACHINE, "",
             f"Sample: {total:,} curated events since {since:%Y-%m-%d}; product "
             f"{hot['product_id']} carries {hot['count'] / total:.1%} of them. App `{app_id}`.",
             "",
             "| variant | s | join/slowest stage | tasks | task p50 ms | task max ms | max/p50 "
             "| shuffle read p50 MB | shuffle read max MB | spill disk MB |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    lines += [f"| {r['variant']} | {r['seconds']} | {r['stage']} | {r['tasks']} | "
              f"{r['task_p50_ms']:.0f} | {r['task_max_ms']:.0f} | "
              f"{r['skew_max_over_p50']} | {r['shuffle_read_p50_mb']} | "
              f"{r['shuffle_read_max_mb']} | {r['spill_disk_mb']} |" for r in results]
    write_text_atomic(out / "skew_experiments.md", "\n".join(lines) + "\n")
    spark.stop()
    return 0



def register(sub, common, month_arg) -> None:
    sub.add_parser("skew", help="hot-product skew test (writes evidence/skew)") \
       .set_defaults(func=skew)
