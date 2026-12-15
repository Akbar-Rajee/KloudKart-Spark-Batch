"""Triple the volume without storing it: the events phase at N times the history.

    python kk.py scale --replicas 3 --scope 2025-11    one month at 3x
    python kk.py scale --replicas 1 --scope 2025-11    the same month at 1x
    python kk.py scale --replicas 3                    whole history at 3x (needs ~25 GB free)
    python kk.py scale --replicas 3 --scan-only        whole history at 3x, key scan only (~6 GB)

The raw exports are read once and every row comes out `replicas` times. The
copies are made distinct by adding `#<copy>` to event_id, session_id and
order_id (copy 0 keeps the original ids). Events the platform re-sent stay
duplicates inside each copy, so the expected duplicate count is exactly
`replicas` times the 1x count. Nothing is stored at 3x except the output,
which goes to the throw-away table lake.bench.events_scale and is dropped
with its files at the end.

The events phase is the same code the build runs (src/kloudkart/events.py:
explicit-schema reads, checks, one key scan, keyed dedupe, the curated write
with the production table properties). It is 76 % of a full rebuild (837 of
1,108 s, evidence/stages/tuned-full-v2.md), so it decides whether the 20- and
3-minute targets hold at three times the data.

Each run appends one JSON line to evidence/scale/scale_test.jsonl.
"""

from __future__ import annotations

import datetime as dt
import json
import sys
import threading
import time

from pyspark.sql import functions as F

from kloudkart import events, sources
from kloudkart.config import load_settings
from kloudkart.runs import MIN_FREE_WHILE_RUNNING_GB, free_gb
from kloudkart.scope import files_in_arrival_window, in_scope
from kloudkart.session import build_session
from kloudkart.tables import COMMON_PROPS

TABLE = "lake.bench.events_scale"
MIN_FREE_GB = 8      # refuse to start below this; the watchdog stops the run at 5 GB


def replicate(raw, n: int):
    """Every row n times. Copies after the first get '#<copy>' on their ids."""
    if n == 1:
        return raw
    copies = F.broadcast(raw.sparkSession.range(n).withColumnRenamed("id", "_copy"))
    j = raw.crossJoin(copies)
    suffix = F.when(F.col("_copy") > 0, F.concat(F.lit("#"), F.col("_copy").cast("string")))
    for c in ("event_id", "session_id", "order_id"):
        j = j.withColumn(c, F.when(F.col(c).isNull(), None)
                         .otherwise(F.concat_ws("", F.col(c), suffix)))
    return j.drop("_copy")


def disk_watchdog(spark, seen: dict) -> threading.Event:
    """Like the one in RunContext: cancel every job if free disk drops below the floor."""
    stop = threading.Event()

    def watch():
        while not stop.wait(5):
            free = free_gb()
            seen["min_free_gb"] = round(min(free, seen.get("min_free_gb", free)), 1)
            if free < MIN_FREE_WHILE_RUNNING_GB:
                print(f"DISK GUARD: {free:.1f} GB free, cancelling", flush=True)
                spark.sparkContext.cancelAllJobs()
                return
    threading.Thread(target=watch, daemon=True).start()
    return stop


def scale(args) -> int:
    if free_gb() < MIN_FREE_GB:
        print(f"only {free_gb():.1f} GB free; need {MIN_FREE_GB} GB to start", file=sys.stderr)
        return 2
    s = load_settings()
    spark = build_session(f"kk-scale-{args.replicas}x-{args.scope or 'full'}", "tuned")
    seen: dict = {}
    stop_watch = disk_watchdog(spark, seen)
    t0 = time.time()

    files = files_in_arrival_window(sources.discover(s.clickstream_dir, "clickstream"),
                                    args.scope)
    products = spark.table(s.table("products")).drop("ingest_run_id")
    raw = replicate(events.read_events(spark, files), args.replicas)
    checked = events.with_period_month(events.add_reject_reason(raw, products))
    scope_cond = F.lit(True) if args.scope is None else F.col("period_month") == args.scope
    valid = checked.filter(scope_cond).filter("reject_reason IS NULL")

    t_scan = time.time()
    scanned = events.scan_event_keys(checked, scope_cond).localCheckpoint(eager=True)
    counts, dups = events.split_event_keys(scanned)
    n_dups = dups.count()
    scan_s = time.time() - t_scan
    read_rows = sum(r["count"] for r in counts)
    footer_rows = sum(f.num_rows for f in files) * args.replicas
    if read_rows != footer_rows:
        raise RuntimeError(f"read {read_rows:,} rows, footers x replicas say {footer_rows:,}")

    written = write_s = None
    if not args.scan_only:
        props = {k: v for k, v in COMMON_PROPS.items() if k != "write.wap.enabled"}
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bench")
        spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
        spark.sql(f"""CREATE TABLE {TABLE} USING iceberg PARTITIONED BY (months(event_ts))
                      TBLPROPERTIES ({", ".join(f"'{k}'='{v}'" for k, v in props.items())})
                      AS SELECT * FROM {s.table('events')} WHERE false""")
        t_write = time.time()
        good = events.finalise(events.drop_duplicates(valid, dups), "scale-test")
        good.writeTo(TABLE).overwrite(in_scope("event_ts", args.scope))
        write_s = time.time() - t_write
        written = spark.table(TABLE).count()
    total_s = time.time() - t0
    stop_watch.set()
    if not args.scan_only:
        spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")

    row = {"replicas": args.replicas, "scope": args.scope or "full", "scan_only": args.scan_only,
           "app_id": spark.sparkContext.applicationId,
           "files": len(files), "raw_rows_read": read_rows, "duplicate_ids": n_dups,
           "rows_written": written, "seconds_total": round(total_s, 1),
           "seconds_key_scan": round(scan_s, 1),
           "seconds_write": round(write_s, 1) if write_s is not None else None,
           "min_free_disk_gb": seen.get("min_free_gb"),
           "taken_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds")}
    print(json.dumps(row))
    out = s.evidence_dir / "scale" / "scale_test.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "a") as f:
        f.write(json.dumps(row) + "\n")
    spark.stop()
    return 0


def set_distribution(args) -> int:
    """Switch the bench copy of events between the v1 layout (range distribution
    and sort, the "before") and the current one (hash, no sort). Used by the
    tuning ladder. Refuses any environment except `bench`."""
    s = load_settings()
    if s.env != "bench":
        print(f"refusing: KK_ENV is {s.env!r}, not 'bench'", file=sys.stderr)
        return 2
    spark = build_session("kk-set-distribution", "default")
    t = s.table("events")
    if args.mode == "range":
        spark.sql(f"ALTER TABLE {t} WRITE ORDERED BY event_date, category, event_type")
    else:
        spark.sql(f"ALTER TABLE {t} WRITE UNORDERED")
        spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('write.distribution-mode' = 'hash')")
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {t}").collect()}
    print(t, {k: props.get(k) for k in ("write.distribution-mode", "sort-order")})
    return 0


def register(sub, common, month_arg) -> None:
    p = sub.add_parser("scale", help="events phase at N times the volume")
    p.add_argument("--replicas", type=int, default=3)
    p.add_argument("--scope", type=month_arg, help="one month YYYY-MM (default: all history)")
    p.add_argument("--scan-only", action="store_true",
                   help="stop after the key scan (the full 3x write needs ~24 GB of shuffle "
                        "and output; the scan alone needs ~6 GB)")
    p.set_defaults(func=scale)
    p = sub.add_parser("set-distribution", help="bench only: switch events write layout")
    p.add_argument("mode", choices=["range", "hash"])
    p.set_defaults(func=set_distribution)
