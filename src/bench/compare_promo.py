"""Compare DuckDB's promotion table with Spark's published one, promotion by promotion.

After `python kk.py duckdb spark 1 history compacted`:

    python kk.py compare-promo scratch/duckdb_spark_history_1x_compacted/promo_performance.csv

Prints one line starting with COMPARE: the promotions in each table, every
difference by promotion and column, and "identical". Money must match to the
pesewa; baseline averages to one part in a billion (plus a pesewa), since the
two engines add up floating-point averages in a different order. A missing
value is not a zero: null on both sides matches, null on one side only is a
difference.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from decimal import Decimal

from kloudkart import config as C
from kloudkart.session import build_session

COLUMNS = ["views", "orders", "net_ghs", "retail_net_ghs", "baseline_days",
           "base_views", "base_orders", "base_net_ghs"]
PESEWA = Decimal("0.01")
AVERAGE_TOLERANCE = Decimal("1e-9")


def tolerance(column: str, spark_value: Decimal) -> Decimal:
    if column.startswith("base_"):
        return abs(spark_value) * AVERAGE_TOLERANCE + PESEWA
    return PESEWA


def value(raw) -> Decimal | None:
    """A cell as a number, or None when it is empty (an empty CSV cell or a SQL null)."""
    if raw is None or raw == "":
        return None
    return Decimal(str(raw))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("duckdb_csv", help="promo_performance.csv written by the DuckDB pipeline")
    a = ap.parse_args()
    with open(a.duckdb_csv, encoding="utf-8") as fh:
        duck = {r["promo_code"]: r for r in csv.DictReader(fh)}
    s = C.load_settings()
    spark = build_session("compare-promo")
    published = {r["promo_code"]: r.asDict() for r in spark.table(s.table("promo_performance")).collect()}
    differences = []
    for code in sorted(set(duck) | set(published)):
        d, p = duck.get(code), published.get(code)
        if d is None or p is None:
            differences.append({"promo": code, "missing_in": "duckdb" if d is None else "spark"})
            continue
        for column in COLUMNS:
            x, y = value(d[column]), value(p[column])
            if x is None and y is None:
                continue
            if x is None or y is None or abs(x - y) > tolerance(column, y):
                differences.append({"promo": code, "column": column, "duckdb": str(x), "spark": str(y)})
    print("COMPARE " + json.dumps({"promotions_duckdb": len(duck), "promotions_spark": len(published),
                                   "compared_columns": COLUMNS, "differences": differences,
                                   "identical": not differences}))
    return 0 if not differences else 1


if __name__ == "__main__":
    sys.exit(main())
