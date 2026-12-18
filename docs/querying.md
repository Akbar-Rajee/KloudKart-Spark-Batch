# Querying the curated history (for Adwoa)

Open JupyterLab (`http://localhost:8888`, the token is in `.env`), start a notebook and run:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
q = lambda sql: spark.sql(sql).toPandas()
```

A notebook cell runs Python, not SQL. SQL typed straight into a cell gives
`SyntaxError: invalid syntax`. That is why every example below is wrapped in
`q(""" ... """)`, which runs the SQL and shows the result as a table. Paste each
one into a cell as it is. Each call takes one SQL statement.

All times are Ghana time (the same as UTC, no daylight saving). Revenue is in cedis.

## The tables you will use

| Table | One row per | Use it for |
|---|---|---|
| `lake.marts.daily_category_activity` | day x category (+ `ALL`) | trends, "last 90 days by day and category" |
| `lake.marts.hourly_activity` | hour x category (+ `ALL`) | intraday questions, promotion windows |
| `lake.marts.promo_performance` | promotion | how each promotion did against ordinary days |
| `lake.marts.promo_baseline_days` | promotion x comparison day | which days a promotion was compared with |
| `lake.curated.events` | storefront event | anything about shopper behaviour |
| `lake.curated.order_lines` | order line | anything about orders and revenue |

Definitions that matter:

* Revenue net of discount (`net_ghs`) is quantity x unit price - discount, for
  delivered and pending lines. Cancelled lines are left out. Returned lines are
  kept apart in `returned_net_ghs`.
* `event_type` uses one vocabulary for both storefront platforms:
  `view, search, cart_add, wishlist, purchase`. The old site said `page_view` and
  the new one `add_to_cart`; both are mapped.
* `customer_id` is NULL for anonymous shoppers on both platforms.
* The `bulk_*` columns isolate the one reseller account (median 110 units per line,
  35 % of all revenue). `retail_net_ghs` excludes it.
* Lines with `status_is_final = false` were still `pending` in the last export.

## Examples

Last 90 days by day and category:

```python
q("""
SELECT activity_date, category, views, orders, net_ghs
FROM lake.marts.daily_category_activity
WHERE activity_date >= date_sub(DATE'2026-09-30', 89) AND category <> 'ALL'
ORDER BY activity_date, category
""")
```

Conversion by device in the last 90 days, straight from the events:

```python
q("""
SELECT device,
       count_if(event_type = 'view')     AS views,
       count_if(event_type = 'purchase') AS purchases
FROM lake.curated.events
WHERE event_ts >= TIMESTAMP'2026-07-03 00:00:00'      -- reads only the last 4 monthly partitions
GROUP BY device
""")
```

Filter on `event_ts` / `order_ts` (or `event_date` / `order_date`). The tables
are partitioned by month on them, so a date filter reads only the months you ask for.

Promotions, best retail lift first:

```python
q("""
SELECT promo_code, category, starts_at, discount_pct, baseline_days,
       round(retail_net_lift * 100, 1) AS retail_lift_pct,
       round(incremental_retail_net_ghs) AS extra_revenue_ghs,
       round(discount_ghs) AS discount_given_ghs
FROM lake.marts.promo_performance
ORDER BY retail_net_lift DESC
""")
```

## Finance corrections: before and after (time travel)

The table is tagged on both sides of every application of Finance's list.

What the figures said before the corrections:

```python
q("""
SELECT sum(net_ghs) FROM lake.curated.order_lines VERSION AS OF 'finance-2026-09-18-before'
WHERE order_ts >= '2026-03-01' AND order_ts < '2026-04-01'
""")
```

And after:

```python
q("""
SELECT sum(net_ghs) FROM lake.curated.order_lines VERSION AS OF 'finance-2026-09-18-after'
WHERE order_ts >= '2026-03-01' AND order_ts < '2026-04-01'
""")
```

Which lines were corrected, and why:

```python
q("""
SELECT order_id, line_no, discount_ghs_exported, discount_ghs, correction_reason
FROM lake.curated.order_lines WHERE correction_reason IS NOT NULL
""")
```

Every row of Finance's list and what became of it:

```python
q("""
SELECT outcome, count(*) AS rows FROM lake.curated.finance_corrections GROUP BY outcome
""")
```

Any earlier published state can also be reached by time, with
`... FOR TIMESTAMP AS OF '2026-12-18 09:00:00'` (a time inside the kept window; older snapshots have been expired). Snapshots are kept 7 days and the
Finance tags 10 years.

## Is what I see complete?

The last runs and whether they finished. A finished run says `succeeded`; a run
with only a `running` row was killed.

```python
q("""
SELECT ingest_run_id, job, status, started_at, seconds
FROM lake.audit.runs ORDER BY started_at DESC LIMIT 10
""")
```

Row accounting of the last successful build (`unexplained` must be 0):

```python
q("""
SELECT source, stage, sum(rows) AS rows
FROM lake.audit.reconciliation
WHERE ingest_run_id = (SELECT ingest_run_id FROM lake.audit.runs
                       WHERE status = 'succeeded' AND job IN ('rebuild', 'reprocess_month')
                       ORDER BY started_at DESC LIMIT 1)
GROUP BY source, stage ORDER BY source, stage
""")
```

## Keeping your own queries fast

Filter on time with a range (`event_ts >= '2026-07-01' AND event_ts < '2026-10-01'`),
not with a function of the column (`date_format(event_ts, ...) = ...`). The range
lets the table skip every month you did not ask for.

One product carries about 17 % of all events. If you join events to anything keyed
on `product_id` through a shuffle (or order lines on `customer_id`, where one bulk
buyer dominates), all of that product's rows go to one task. Join lookups with a
broadcast hint instead: `SELECT /*+ BROADCAST(p) */ ... JOIN lake.curated.products p
USING (product_id)`. We measured this as 2x faster with no straggler
([ADR-004](../decisions/ADR-004-uneven-work.md)).
