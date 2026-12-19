"""Order rules and Finance's correction list, on hand-made rows."""

import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from kloudkart import orders, sources


def write_orders(tmp_path, folder, contract, rows):
    d = tmp_path / "orders" / folder
    d.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=contract.arrow), d / "part-00000.parquet")
    return sources.discover(tmp_path / "orders", "orders")


def order(**kw):
    row = {"order_id": "KK-1", "line_no": 1, "customer_id": 7, "product_id": 10001, "quantity": 1,
               "unit_price_ghs": Decimal("100.00"), "discount_ghs": Decimal("0.00"), "promo_code": None,
               "channel": "app", "city": "Accra", "status": "delivered",
               "exported_at": dt.datetime(2026, 6, 2, 2, 15)}
    row.update(kw)
    return row


@pytest.mark.parametrize("recorded, channel, expected_shift", [
    (dt.datetime(2025, 2, 28, 23, 30), "app", 0),       # day before the fault
    (dt.datetime(2025, 3, 1, 1, 10), "app", -3600),     # first faulty local day
    (dt.datetime(2025, 3, 1, 1, 10), "web", 0),         # only the app channel
    (dt.datetime(2026, 4, 30, 23, 59), "app", -3600),   # last faulty day
    (dt.datetime(2026, 5, 1, 2, 0), "app", 0),          # after the fix
])
def test_gateway_clock_fix_window(spark, tmp_path, recorded, channel, expected_shift):
    files = write_orders(tmp_path, "export_date=2026-06-02", sources.ORDERS_LEGACY,
                         [order(order_ts=recorded, channel=channel)])
    r = orders.read_orders(spark, files).first()
    assert r.ts_correction_seconds == expected_shift
    assert r.order_ts == recorded + dt.timedelta(seconds=expected_shift)
    assert r.order_ts_recorded == recorded
    assert r.arrival_partition == "2026-06-02"
    assert r.source_file == "orders/export_date=2026-06-02/part-00000.parquet"


def test_platform_customer_ids_become_numbers_and_bad_ones_are_quarantined(spark, tmp_path):
    files = write_orders(tmp_path, "export_date=2025-09-02", sources.ORDERS_PLATFORM, [
        order(order_id="KK-1", customer_id="C0001234", order_ts=dt.datetime(2025, 8, 3, 10)),
        order(order_id="KK-2", customer_id="1234", order_ts=dt.datetime(2025, 8, 3, 10))])
    products = spark.createDataFrame([(10001, "Phones and Accessories")],
                                     "product_id int, category string")
    got = {r.order_id: r for r in
           orders.add_reject_reason(orders.read_orders(spark, files), products).collect()}
    assert got["KK-1"].customer_id == 1234 and got["KK-1"].reject_reason is None
    assert got["KK-2"].reject_reason == "bad_customer_id"


def test_boundary_hour_is_settled_by_purchase_events(spark, tmp_path):
    files = write_orders(tmp_path, "export_date=2026-06-02", sources.ORDERS_PLATFORM, [
        # last faulty day, 23:40 real time, recorded 00:40 the next day
        order(order_id="KK-late", customer_id="C0000001", order_ts=dt.datetime(2026, 5, 1, 0, 40)),
        # first good day, 00:40 real time, recorded correctly
        order(order_id="KK-early", customer_id="C0000002", order_ts=dt.datetime(2026, 5, 1, 0, 40))])
    purchases = spark.createDataFrame([
        ("KK-late", dt.datetime(2026, 4, 30, 23, 39, 30)),
        ("KK-early", dt.datetime(2026, 5, 1, 0, 39, 30))], "order_id string, event_ts timestamp")
    got = {r.order_id: r for r in
           orders.resolve_skew_boundary(orders.read_orders(spark, files), purchases).collect()}
    assert got["KK-late"].order_ts == dt.datetime(2026, 4, 30, 23, 40)
    assert got["KK-late"].ts_correction_seconds == -3600
    assert got["KK-early"].order_ts == dt.datetime(2026, 5, 1, 0, 40)
    assert got["KK-early"].ts_correction_seconds == 0


def test_reexport_latest_copy_wins(spark):
    rows = [("KK-1", 1, "pending", dt.datetime(2025, 12, 2, 2, 15), "a"),
            ("KK-1", 1, "delivered", dt.datetime(2026, 1, 5, 2, 15), "b"),
            ("KK-2", 1, "delivered", dt.datetime(2025, 12, 2, 2, 15), "a")]
    df = spark.createDataFrame(rows, "order_id string, line_no int, status string, "
                                     "exported_at timestamp, source_file string")
    kept, _ = orders.split_copies(df)
    out = {r.order_id: r for r in kept.collect()}
    assert out["KK-1"].status == "delivered" and out["KK-1"].export_copies == 2
    assert out["KK-2"].export_copies == 1


def test_superseded_copy_is_quarantined_not_dropped(spark):
    rows = [("KK-1", 1, "pending", dt.datetime(2025, 12, 2, 2, 15), "a"),
            ("KK-1", 1, "delivered", dt.datetime(2026, 1, 5, 2, 15), "b"),
            ("KK-2", 1, "delivered", dt.datetime(2025, 12, 2, 2, 15), "a")]
    df = spark.createDataFrame(rows, "order_id string, line_no int, status string, "
                                     "exported_at timestamp, source_file string")
    kept_df, superseded = orders.split_copies(df)
    kept = kept_df.count()
    old = superseded.collect()
    # every raw row is either kept or quarantined, never both, never neither
    assert kept + len(old) == len(rows)
    assert len(old) == 1
    assert (old[0].order_id, old[0].status, old[0].source_file) == ("KK-1", "pending", "a")
    assert old[0].reject_reason == "superseded_by_later_export"
    assert old[0].kept_source_file == "b" and old[0].export_copies == 2


def test_tied_copies_in_one_file_split_the_same_way_every_time(spark):
    """Two copies of one line in ONE export file tie on export time and file name.
    split_copies evaluates the ranking twice; the row-hash tie-break must make both
    evaluations pick the same winner: one kept, the other quarantined."""
    t = dt.datetime(2025, 12, 2, 2, 15)
    rows = [("KK-1", 1, "pending", t, "a"), ("KK-1", 1, "delivered", t, "a"),
            ("KK-1", 1, "cancelled", t, "a")]
    df = spark.createDataFrame(rows, "order_id string, line_no int, status string, "
                                     "exported_at timestamp, source_file string").repartition(3)
    for _ in range(3):                       # same answer on every evaluation
        kept_df, superseded = orders.split_copies(df)
        kept = [r.status for r in kept_df.collect()]
        lost = sorted(r.status for r in superseded.collect())
        assert len(kept) == 1
        assert sorted(kept + lost) == ["cancelled", "delivered", "pending"]   # each row exactly once


def test_every_awkward_correction_row_gets_an_outcome(spark):
    raw = spark.createDataFrame([
        ("KK-1", "1", "10.00", "promo discount not recorded on app orders", "2026-09-18", 2),
        ("KK-1", "1", "10.00", "promo discount not recorded on app orders", "2026-09-18", 3),  # dup
        ("KK-9", "1", "50.00", "customer complaint refund", "2026-09-18", 4),                 # no line
        ("KK-2", "1", "5.00", "x", "2026-09-18", 5),                                          # conflict
        ("KK-2", "1", "6.00", "x", "2026-09-18", 6),                                          # conflict
        ("KK-3", "1", "500.00", "x", "2026-09-18", 7),                                        # > gross
        ("KK-4", "one", "1.00", "x", "2026-09-18", 8),                                        # unreadable
    ], "order_id string, line_no string, correct_discount_ghs string, reason string, "
       "raised_on string, file_row int")
    lines = spark.createDataFrame([
        ("KK-1", 1, dt.datetime(2026, 3, 5, 19), Decimal("100.00"), Decimal("0.00")),
        ("KK-2", 1, dt.datetime(2026, 3, 5, 19), Decimal("100.00"), Decimal("0.00")),
        ("KK-3", 1, dt.datetime(2026, 3, 5, 19), Decimal("100.00"), Decimal("0.00")),
    ], "order_id string, line_no int, order_ts timestamp, gross_ghs decimal(14,2), "
       "discount_before decimal(12,2)")
    got = {r.file_row: r.outcome for r in orders.classify_corrections(raw, lines).collect()}
    assert got == {2: "applied", 3: "duplicate_in_file", 4: "no_matching_order_line",
                   5: "conflicting_amounts", 6: "conflicting_amounts", 7: "invalid", 8: "invalid"}


def test_lines_not_on_the_list_do_not_change_any_outcome(spark):
    # classify_corrections reads only the lines the list names; the outcome of
    # every row must be the same as with the whole table.
    raw = spark.createDataFrame([
        ("KK-1", "1", "10.00", "x", "2026-09-18", 2),
        ("KK-9", "1", "5.00", "x", "2026-09-18", 3),
        (" KK-2 ", " 2 ", "1.00", "x", "2026-09-18", 4),        # padded, still matches
    ], "order_id string, line_no string, correct_discount_ghs string, reason string, "
       "raised_on string, file_row int")
    rows = [(f"KK-{i}", n, dt.datetime(2026, 3, 5, 19), Decimal("100.00"), Decimal("0.00"))
            for i in range(1, 200) for n in (1, 2)]
    lines = spark.createDataFrame(rows, "order_id string, line_no int, order_ts timestamp, "
                                        "gross_ghs decimal(14,2), discount_before decimal(12,2)")
    got = {r.file_row: (r.outcome, r.gross_ghs) for r in
           orders.classify_corrections(raw, lines).collect()}
    assert got == {2: ("applied", Decimal("100.00")), 3: ("applied", Decimal("100.00")),
                   4: ("applied", Decimal("100.00"))}


def test_bounded_merge_changes_exactly_what_the_unbounded_one_does(spark, tmp_path):
    spark.conf.set("spark.sql.catalog.kkmerge", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.kkmerge.type", "hadoop")
    spark.conf.set("spark.sql.catalog.kkmerge.warehouse", str(tmp_path / "wh"))
    lines = spark.createDataFrame([
        ("KK-1", 1, dt.datetime(2025, 10, 31, 23, 59), Decimal("100.00"), Decimal("0.00")),
        ("KK-2", 1, dt.datetime(2025, 11, 15, 12), Decimal("100.00"), Decimal("0.00")),
        ("KK-3", 1, dt.datetime(2025, 11, 30, 23, 59, 59, 999999), Decimal("80.00"), Decimal("0.00")),
        ("KK-4", 1, dt.datetime(2025, 12, 1), Decimal("50.00"), Decimal("0.00")),
    ], "order_id string, line_no int, order_ts timestamp, gross_ghs decimal(14,2), "
       "discount_ghs decimal(12,2)")
    fixes = spark.createDataFrame([
        ("KK-2", 1, Decimal("10.00"), "r", dt.date(2026, 9, 18), dt.datetime(2025, 11, 15, 12)),
        ("KK-3", 1, Decimal("20.00"), "r", dt.date(2026, 9, 18),
         dt.datetime(2025, 11, 30, 23, 59, 59, 999999)),
    ], "order_id string, line_no int, correct_discount_ghs decimal(12,2), reason string, "
       "raised_on date, order_ts timestamp")
    fixes.createOrReplaceTempView("kk_test_fixes")
    results = []
    for name, bounded in (("plain", False), ("bounded", True)):
        t = f"kkmerge.db.{name}"
        spark.sql(f"CREATE TABLE {t} (order_id string, line_no int, order_ts timestamp, "
                  "gross_ghs decimal(14,2), discount_ghs decimal(12,2)) USING iceberg "
                  "PARTITIONED BY (months(order_ts))")
        lines.writeTo(t).append()
        on = orders.order_ts_range(fixes) if bounded else ""
        spark.sql(f"""MERGE INTO {t} t USING kk_test_fixes c
                      ON t.order_id = c.order_id AND t.line_no = c.line_no {on}
                      WHEN MATCHED THEN UPDATE SET t.discount_ghs = c.correct_discount_ghs""")
        results.append(sorted(spark.table(t).collect()))
    assert orders.order_ts_range(fixes).startswith(" AND t.order_ts BETWEEN TIMESTAMP '2025-11-15 12:00:00.000000'")
    assert results[0] == results[1]
    assert {r.order_id: r.discount_ghs for r in results[1]}["KK-3"] == Decimal("20.00")
