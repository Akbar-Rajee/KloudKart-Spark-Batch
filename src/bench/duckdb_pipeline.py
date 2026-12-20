"""The single-machine alternative: the same curated build and promotion report
in DuckDB, in one process, with no cluster.

Same inputs and same rules as the Spark pipeline (contracts checked first with
the same code, one event vocabulary, re-sent events removed, latest export
wins, gateway clock fix including the boundary hour, Finance corrections, the
same promotion window and baseline definitions). Same outputs: curated events
and order lines as zstd Parquet, plus the promotion table as CSV, so the
figures can be compared with Spark's.

    python kk.py duckdb laptop      inside the 2 GB / 2 CPU laptop limits
    python kk.py duckdb spark       inside the 6 GB / 4 CPU Spark limits

kk.py runs it under mem_probe.py to record peak memory.
"""

from __future__ import annotations

import argparse
import datetime as dt
import glob
import json
import os
import shutil
import sys
import time
from pathlib import Path

# Plain Python in the container: make the pipeline package, the libraries
# installed by `python kk.py deps`, and the image's PySpark importable.
WORK = Path(__file__).resolve().parents[2]
SPARK_PY = Path(os.environ.get("SPARK_HOME", "/usr/local/spark")) / "python"
sys.path[:0] = [str(WORK / "src"), str(WORK / ".pylibs"), str(SPARK_PY),
                *glob.glob(str(SPARK_PY / "lib" / "py4j-*.zip"))]

import duckdb  # noqa: E402  (needs the path above)

from bench.cli import duckdb_size  # noqa: E402  (needs the path above)
from kloudkart import config as C  # noqa: E402  (needs the path above)
from kloudkart import sources  # noqa: E402  (needs the path above)
from kloudkart.files import write_json_atomic  # noqa: E402  (needs the path above)

T0 = time.time()
TIMINGS: list[dict] = []


def step(con, name: str, sql: str):
    t = time.time()
    con.execute(sql)
    TIMINGS.append({"step": name, "seconds": round(time.time() - t, 2)})
    print(f"  {name:32s} {time.time() - t:8.1f}s", flush=True)


def lst(paths: list[str]) -> str:
    return "[" + ",".join(f"'{p}'" for p in paths) + "]"


class InputMissing(RuntimeError):
    """The input folder holds nothing to read; nothing was run."""


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True, type=Path)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--memory-limit", type=duckdb_size, default="1500MB")
    ap.add_argument("--threads", type=int, default=2)
    ap.add_argument("--max-spill", type=duckdb_size, default="8GB",
                    help="cap on DuckDB's spill files: fail rather than fill the host disk")
    ap.add_argument("--replicas", type=int, default=1,
                    help="read the history N times with distinct ids (volume x N)")
    ap.add_argument("--compacted", type=Path, default=None,
                    help="read the clickstream from compact_raw.py's output (one file per "
                         "arrival folder, original path in source_file) instead of the raw files")
    return ap.parse_args()


def main() -> int:
    ns = parse_args()
    if ns.out.exists():
        shutil.rmtree(ns.out)
    ns.out.mkdir(parents=True)
    spill = ns.out / "spill"
    spill.mkdir()

    s = C.Settings(data_root=ns.data, env="bench", evidence_dir=Path("/tmp"))
    t = time.time()
    ev_files = sources.discover(s.clickstream_dir, "clickstream")
    or_files = sources.discover(s.orders_dir, "orders")
    TIMINGS.append({"step": "contracts", "seconds": round(time.time() - t, 2)})

    con = duckdb.connect()
    con.execute(f"SET memory_limit = '{ns.memory_limit}'")
    con.execute(f"SET threads = {ns.threads}")
    con.execute(f"SET temp_directory = '{spill}'")
    con.execute(f"SET max_temp_directory_size = '{ns.max_spill}'")
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET preserve_insertion_order = false")

    def paths(files, contract):
        return lst([f.path for f in sources.files_for(files, contract)])

    if ns.compacted:
        # The same rows, merged per arrival folder; each row's original path is
        # in source_file, so arrival order and lineage are decided as before.
        def merged(contract):
            found = sorted(glob.glob(str(ns.compacted / "clickstream" / contract.replace("/", "_")
                                         / "*.parquet")))
            if not found:
                raise InputMissing(f"no compacted files for {contract} under {ns.compacted}")
            return lst(found)
        leg, plat = merged("clickstream/legacy"), merged("clickstream/platform")
        src, read_opt = "source_file", ""
    else:
        leg = paths(ev_files, "clickstream/legacy")
        plat = paths(ev_files, "clickstream/platform")
        src, read_opt = "filename", ", filename=true"
    oleg = paths(or_files, "orders/legacy")
    oplat = paths(or_files, "orders/platform")
    reps = f"range(0, {ns.replicas}) r(rep)"
    rid = "CASE WHEN rep = 0 THEN '' ELSE '#' || rep END"   # distinct ids per replica

    arrival = f"""CASE WHEN {src} LIKE '%ingest_date=%'
                      THEN regexp_extract({src}, 'ingest_date=([0-9-]{{10}})', 1)
                      ELSE regexp_extract({src}, 'year=([0-9]{{4}})', 1) || '-' ||
                           regexp_extract({src}, 'month=([0-9]{{2}})', 1) END"""
    step(con, "reference", f"""
        CREATE TABLE products AS SELECT product_id::INT product_id, category,
            list_price_ghs::DECIMAL(12,2) list_price_ghs
        FROM read_parquet('{s.products_file}');
        CREATE TABLE promos AS SELECT promo_code, promo_name, category,
            discount_pct::INT discount_pct,
            strptime(starts_at_local, '%Y-%m-%d %H:%M') starts_at,
            strptime(ends_at_local, '%Y-%m-%d %H:%M') ends_at
        FROM read_csv('{s.promotions_file}', header=true, all_varchar=true);
    """)
    step(con, "events_raw_view", f"""
        CREATE VIEW events_raw AS
        SELECT event_id || {rid} event_id, event_ts::TIMESTAMP event_ts,
               CASE event_type WHEN 'page_view' THEN 'view' ELSE event_type END event_type,
               session_id || {rid} session_id, customer_id, product_id,
               round(price_ghs, 2)::DECIMAL(12,2) price_ghs, device, city, referrer,
               order_id || {rid} order_id, NULL::VARCHAR app_version, 'legacy' source_system,
               event_type source_event_type, {arrival} arrival_partition, {src} source_file
        FROM read_parquet({leg}{read_opt}), {reps}
        UNION ALL
        SELECT event_id || {rid}, timezone('UTC', event_ts)::TIMESTAMP,
               CASE event_type WHEN 'add_to_cart' THEN 'cart_add' ELSE event_type END,
               session_id || {rid}, NULLIF(customer_id, 0), product_id,
               (price_pesewas::DECIMAL(18,0) / 100)::DECIMAL(12,2), device, city, referrer,
               order_id || {rid}, app_version, 'platform', event_type, {arrival}, {src}
        FROM read_parquet({plat}{read_opt}), {reps};
    """)
    # Same algorithm as Spark (ADR-003): find duplicated ids on narrow keys,
    # then keep the first-arriving copy; no window over full-width rows.
    # Two passes, as in Spark's key scan: the first keeps only the id and a
    # count for each of the ~108 M ids; the second builds the first-arrival key
    # (a ~100-byte string) for the ~0.5 M duplicated ids only. One pass that
    # kept that string for every id grew past the 6 GB box at full scale.
    step(con, "event_duplicate_ids", """
        CREATE TABLE dup_ids AS
        SELECT event_id FROM events_raw GROUP BY event_id HAVING count(*) > 1;
    """)
    step(con, "event_duplicate_keys", """
        CREATE TABLE dup AS
        SELECT e.event_id, min(e.arrival_partition || '|' || e.source_file) keep_key,
               count(*)::INT copies_received
        FROM events_raw e SEMI JOIN dup_ids USING (event_id) GROUP BY e.event_id;
    """)
    step(con, "events_curated_parquet", f"""
        COPY (
          SELECT e.*, p.category, coalesce(d.copies_received, 1) copies_received,
                 strftime(e.event_ts, '%Y-%m') AS month
          FROM events_raw e
          LEFT JOIN dup d USING (event_id)
          LEFT JOIN products p USING (product_id)
          WHERE (d.event_id IS NULL OR e.arrival_partition || '|' || e.source_file = d.keep_key)
            AND e.event_type IN ('view','search','cart_add','wishlist','purchase')
            AND e.event_ts >= TIMESTAMP '{C.EARLIEST_PLAUSIBLE}'
        ) TO '{ns.out}/events' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (month));
    """)
    lo = dt.datetime.combine(C.GATEWAY_SKEW_UNTIL + dt.timedelta(days=1), dt.time())
    step(con, "order_lines_curated_parquet", f"""
        CREATE TABLE ol_raw AS
        SELECT order_id || {rid} order_id, line_no, customer_id::BIGINT customer_id, product_id,
               quantity, unit_price_ghs, discount_ghs, promo_code, order_ts AS recorded, channel,
               city, status, exported_at, filename source_file
        FROM read_parquet({oleg}, filename=true), {reps}
        UNION ALL
        SELECT order_id || {rid}, line_no, regexp_extract(customer_id, '^C([0-9]{{7}})$', 1)::BIGINT,
               product_id, quantity, unit_price_ghs, discount_ghs, promo_code, order_ts, channel,
               city, status, exported_at, filename
        FROM read_parquet({oplat}, filename=true), {reps};

        CREATE TABLE last_buy AS
        SELECT order_id, max(event_ts) last_buy FROM read_parquet('{ns.out}/events/*/*.parquet')
        WHERE event_type = 'purchase'
          AND event_ts >= TIMESTAMP '{lo}' - INTERVAL 2 HOUR AND event_ts < TIMESTAMP '{lo}' + INTERVAL 1 HOUR
        GROUP BY ALL;

        CREATE TABLE corr AS
        SELECT DISTINCT trim(order_id) order_id, try_cast(line_no AS INT) line_no,
               try_cast(correct_discount_ghs AS DECIMAL(12,2)) amt
        FROM read_csv('{s.corrections_file}', header=true, all_varchar=true);

        CREATE TABLE order_lines AS
        WITH o AS (
          SELECT r.*,
            CASE WHEN channel = '{C.GATEWAY_SKEW_CHANNEL}'
                  AND (recorded - INTERVAL {C.GATEWAY_SKEW_SECONDS} SECOND)::DATE
                      BETWEEN DATE '{C.GATEWAY_SKEW_FROM}' AND DATE '{C.GATEWAY_SKEW_UNTIL}'
                  AND NOT (recorded >= TIMESTAMP '{lo}' AND recorded < TIMESTAMP '{lo}' + INTERVAL 1 HOUR
                           AND epoch(recorded) - epoch(b.last_buy) BETWEEN 0 AND 120)
                 THEN -{C.GATEWAY_SKEW_SECONDS} ELSE 0 END ts_correction_seconds
          FROM ol_raw r LEFT JOIN last_buy b USING (order_id)
        ), d AS (
          SELECT *, count(*) OVER w export_copies,
                 row_number() OVER (PARTITION BY order_id, line_no
                                    ORDER BY exported_at DESC, source_file DESC) rn
          FROM o WINDOW w AS (PARTITION BY order_id, line_no)
        )
        SELECT d.order_id, d.line_no, recorded + to_seconds(ts_correction_seconds) order_ts,
               d.customer_id, d.product_id, p.category, d.quantity, d.unit_price_ghs,
               (d.quantity * d.unit_price_ghs)::DECIMAL(14,2) gross_ghs,
               coalesce(c.amt, d.discount_ghs) discount_ghs, d.discount_ghs discount_ghs_exported,
               (d.quantity * d.unit_price_ghs - coalesce(c.amt, d.discount_ghs))::DECIMAL(14,2) net_ghs,
               d.promo_code, d.channel, d.city, d.status, d.export_copies
        FROM d LEFT JOIN products p USING (product_id)
        LEFT JOIN corr c ON c.order_id = d.order_id AND c.line_no = d.line_no
        WHERE rn = 1;

        COPY (SELECT *, strftime(order_ts, '%Y-%m') AS month FROM order_lines)
          TO '{ns.out}/order_lines' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (month));
    """)
    step(con, "hourly_activity", f"""
        CREATE TABLE bulk AS SELECT customer_id FROM order_lines GROUP BY 1
          HAVING quantile_cont(quantity, 0.5) >= 10;
        CREATE TABLE ev_h AS
        SELECT date_trunc('hour', event_ts) hour_start, coalesce(category, 'ALL') category,
               count(*) FILTER (WHERE event_type = 'view') AS views,
               count(*) FILTER (WHERE event_type = 'cart_add') AS cart_adds,
               count(*) FILTER (WHERE event_type = 'purchase') AS purchase_events
        FROM read_parquet('{ns.out}/events/*/*.parquet')
        GROUP BY GROUPING SETS ((1, category), (1))
        HAVING NOT (GROUPING(category) = 0 AND category IS NULL);
        CREATE TABLE ol_h AS
        SELECT date_trunc('hour', order_ts) hour_start, coalesce(category, 'ALL') category,
               count(DISTINCT order_id) FILTER (WHERE status != 'cancelled') AS orders,
               sum(net_ghs) FILTER (WHERE status IN ('delivered','pending')) AS net_ghs,
               sum(net_ghs) FILTER (WHERE status IN ('delivered','pending')
                                    AND customer_id IN (SELECT customer_id FROM bulk)) AS bulk_net_ghs
        FROM order_lines GROUP BY GROUPING SETS ((1, category), (1));
    """)
    step(con, "promo_performance", f"""
        CREATE TABLE excluded AS
          SELECT DISTINCT unnest(generate_series(starts_at::DATE,
                 (ends_at - INTERVAL 1 SECOND)::DATE, INTERVAL 1 DAY))::DATE d FROM promos
          UNION SELECT unnest([{", ".join(f"DATE '{d}'" for d in C.DARK_DAYS)}]);
        CREATE MACRO season(x) AS CASE WHEN month(x) = 12 AND day(x) <= 24 THEN 'peak'
                                       WHEN month(x) = 1 AND day(x) <= 10 THEN 'lull'
                                       ELSE 'normal' END;
        CREATE TABLE windows AS
          SELECT promo_code, category, starts_at, ends_at, 0 shift_days FROM promos
          UNION ALL
          SELECT p.promo_code, p.category, p.starts_at + to_days(k * 7), p.ends_at + to_days(k * 7), k * 7
          FROM promos p, (SELECT unnest([-5,-4,-3,-2,-1,1,2,3,4,5]) k)
          WHERE (p.starts_at + to_days(k * 7))::DATE BETWEEN DATE '{C.HISTORY_START}' AND DATE '{C.HISTORY_END}'
            AND season((p.starts_at + to_days(k * 7))::DATE) = season(p.starts_at::DATE)
            AND (p.starts_at + to_days(k * 7))::DATE NOT IN (SELECT d FROM excluded);
        CREATE TABLE w_sum AS
          SELECT w.promo_code, w.shift_days,
                 coalesce(sum(e.views), 0) AS views, coalesce(sum(e.cart_adds), 0) AS cart_adds,
                 coalesce(sum(e.purchase_events), 0) AS purchase_events
          FROM windows w LEFT JOIN ev_h e ON e.category = w.category
               AND e.hour_start >= w.starts_at AND e.hour_start < w.ends_at
          GROUP BY ALL;
        CREATE TABLE w_ord AS
          SELECT w.promo_code, w.shift_days, coalesce(sum(o.orders), 0) AS orders,
                 coalesce(sum(o.net_ghs), 0) AS net_ghs, coalesce(sum(o.bulk_net_ghs), 0) AS bulk_net_ghs
          FROM windows w LEFT JOIN ol_h o ON o.category = w.category
               AND o.hour_start >= w.starts_at AND o.hour_start < w.ends_at
          GROUP BY ALL;
        CREATE TABLE promo_perf AS
          WITH x AS (SELECT * FROM w_sum JOIN w_ord USING (promo_code, shift_days))
          SELECT i.promo_code, i.views, i.cart_adds, i.purchase_events, i.orders, i.net_ghs,
                 i.net_ghs - i.bulk_net_ghs AS retail_net_ghs,
                 count(b.shift_days) AS baseline_days, avg(b.views) AS base_views, avg(b.orders) AS base_orders,
                 avg(b.net_ghs) AS base_net_ghs, avg(b.net_ghs - b.bulk_net_ghs) AS base_retail_net_ghs
          FROM x i LEFT JOIN x b ON b.promo_code = i.promo_code AND b.shift_days != 0
          WHERE i.shift_days = 0 GROUP BY ALL ORDER BY 1;
        COPY promo_perf TO '{ns.out}/promo_performance.csv' (HEADER);
    """)
    counts = {
        "events_curated": con.execute(
            f"SELECT count(*) FROM read_parquet('{ns.out}/events/*/*.parquet')").fetchone()[0],
        "order_lines_curated": con.execute("SELECT count(*) FROM order_lines").fetchone()[0],
    }
    total = round(time.time() - T0, 1)
    doc = {"data": str(ns.data), "compacted": str(ns.compacted) if ns.compacted else None,
           "replicas": ns.replicas, "memory_limit": ns.memory_limit,
           "threads": ns.threads, "seconds": total, "steps": TIMINGS, "counts": counts,
           "duckdb": duckdb.__version__}
    write_json_atomic(ns.out / "run.json", doc)
    shutil.rmtree(spill, ignore_errors=True)
    print(json.dumps(doc, indent=2))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except InputMissing as exc:
        sys.exit(f"duckdb_pipeline: {exc}")
