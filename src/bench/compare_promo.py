"""Compare DuckDB's promotion table with Spark's published one, promotion by promotion.

Run inside the Spark container after `python kk.py duckdb spark 1 history compacted`:

    PYTHONPATH=src:.pylibs:$SPARK_HOME/python:<py4j zip> \\
        python src/bench/compare_promo.py scratch/duckdb_spark_history_1x_compacted/promo_performance.csv

Prints one line starting with COMPARE: the promotions in each table, every
difference by promotion and column, and "identical". Money must match to the
pesewa; baseline averages to one part in a billion (plus a pesewa), since the
two engines add up floating-point averages in a different order.
"""

from __future__ import annotations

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


def main() -> int:
    with open(sys.argv[1], encoding="utf-8") as fh:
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
            if d[column] in ("", None) and p[column] is None:
                continue
            a, b = Decimal(str(d[column] or 0)), Decimal(str(p[column] or 0))
            if abs(a - b) > tolerance(column, b):
                differences.append({"promo": code, "column": column, "duckdb": str(a), "spark": str(b)})
    print("COMPARE " + json.dumps({"promotions_duckdb": len(duck), "promotions_spark": len(published),
                                   "compared_columns": COLUMNS, "differences": differences,
                                   "identical": not differences}))
    return 0 if not differences else 1


if __name__ == "__main__":
    sys.exit(main())
