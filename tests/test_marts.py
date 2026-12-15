"""Unit tests for the marts: the daily roll-up (M001) and the bulk-buyer rule."""

import datetime as dt
from decimal import Decimal

from kloudkart import marts

D0 = Decimal("0.00")


def _hour(spark, rows):
    cols = ["hour_start", "category", "views", "searches", "cart_adds", "wishlists",
            "purchase_events", "orders", "bulk_orders", "units", "gross_ghs", "discount_ghs",
            "net_ghs", "bulk_net_ghs", "returned_net_ghs", "pending_net_ghs"]
    full = [(h, c, v, 0, 0, 0, 0, o, 0, o, Decimal(n), D0, Decimal(n), D0, D0, D0)
            for h, c, v, o, n in rows]
    schema = ("hour_start timestamp, category string, views long, searches long, "
              "cart_adds long, wishlists long, purchase_events long, orders long, "
              "bulk_orders long, units long, gross_ghs decimal(38,2), discount_ghs decimal(38,2), "
              "net_ghs decimal(38,2), bulk_net_ghs decimal(38,2), "
              "returned_net_ghs decimal(38,2), pending_net_ghs decimal(38,2)")
    return spark.createDataFrame(full, schema).select(*cols)


def test_daily_is_sum_of_hours_and_flags_promotion_days(spark):
    d1, d2 = dt.datetime(2026, 9, 1), dt.datetime(2026, 9, 2)
    hourly = _hour(spark, [
        (d1, "Fashion", 10, 1, "5.00"), (d1.replace(hour=13), "Fashion", 5, 2, "7.50"),
        (d1, "Groceries", 3, 0, "0.00"), (d1, "ALL", 13, 1, "5.00"),
        (d1.replace(hour=13), "ALL", 5, 2, "7.50"),
        (d2, "Fashion", 1, 0, "0.00"), (d2, "Groceries", 1, 0, "0.00"), (d2, "ALL", 2, 0, "0.00"),
    ])
    promos = spark.createDataFrame(
        # A Fashion flash sale on day 1 and a site-wide day sale that ends at
        # midnight exactly (end is exclusive, so day 3 is not touched).
        [("Fashion", dt.datetime(2026, 9, 1, 19), dt.datetime(2026, 9, 1, 21)),
         ("Fashion", dt.datetime(2026, 9, 1, 10), dt.datetime(2026, 9, 1, 12)),
         ("ALL", dt.datetime(2026, 9, 2), dt.datetime(2026, 9, 3))],
        "category string, starts_at timestamp, ends_at timestamp")

    out = {(r["activity_date"].isoformat(), r["category"]): r
           for r in marts.daily_category_activity(hourly, promos, None, "run").collect()}

    assert len(out) == 6                       # one row per day x category, no fan-out
    f1 = out[("2026-09-01", "Fashion")]
    assert (f1["views"], f1["orders"], f1["net_ghs"]) == (15, 3, Decimal("12.50"))
    assert f1["had_promotion"] is True
    assert out[("2026-09-01", "Groceries")]["had_promotion"] is False
    assert out[("2026-09-01", "ALL")]["had_promotion"] is True
    assert out[("2026-09-02", "Groceries")]["had_promotion"] is True   # site-wide sale
    assert ("2026-09-03", "ALL") not in out


def test_bulk_buyer_is_median_quantity_ten_or_more(spark):
    lines = spark.createDataFrame(
        [(1, 110), (1, 2), (1, 150), (2, 1), (2, 30), (2, 1)],
        "customer_id long, quantity int")
    assert [r["customer_id"] for r in marts.bulk_buyers(lines).collect()] == [1]


def _perf(spark, rows):
    """promo_performance rows with only what grade_promotions reads."""
    schema = ("promo_code string, baseline_days int, retail_net_ghs decimal(38,2), "
              "net_ghs decimal(38,2), bulk_net_ghs decimal(38,2), "
              "base_retail_net_ghs double, base_retail_net_sd double, "
              "pending_share double, corrections_applied long")
    return spark.createDataFrame(
        [(c, n, Decimal(r), Decimal(r), D0, b, sd, p, k) for c, n, r, b, sd, p, k in rows], schema)


def test_grade_separates_firm_provisional_weak_and_unmeasurable(spark):
    perf = _perf(spark, [
        # code       days  in-window  base   sd    pending corrected
        ("FIRM",     8,    "1000.00", 100.0, 10.0, 0.05,   0),
        ("PENDING",  8,    "1000.00", 100.0, 10.0, 0.60,   0),
        ("THIN",     2,    "1000.00", 100.0, 10.0, 0.05,   0),
        ("NOISY",    8,    "130.00",  100.0, 60.0, 0.05,   0),
        ("NONE",     0,    "1000.00", None,  None, 0.05,   0),
        ("CORR",     8,    "1000.00", 100.0, 10.0, 0.05,   3),
    ])
    out = {r["promo_code"]: r for r in marts.grade_promotions(perf).collect()}

    assert out["FIRM"]["confidence"] == "firm"
    assert out["FIRM"]["confidence_reasons"] == []
    # 95 % range around lift 9.0: baseline 100 +- 2.365 * 10 / sqrt(8)
    m = 2.365 * 10 / 8 ** 0.5
    assert abs(out["FIRM"]["retail_net_lift_low"] - (1000 / (100 + m) - 1)) < 1e-9
    assert abs(out["FIRM"]["retail_net_lift_high"] - (1000 / (100 - m) - 1)) < 1e-9

    assert out["PENDING"]["confidence"] == "provisional"
    assert "60 % of the window's revenue is still pending" in out["PENDING"]["confidence_reasons"][0]
    assert out["THIN"]["confidence"] == "weak"
    assert out["THIN"]["confidence_reasons"][0] == "only 2 comparable ordinary day(s)"
    # in-window 130 against a baseline that swings by +-60: the range includes no effect
    assert out["NOISY"]["confidence"] == "weak"
    assert out["NOISY"]["retail_net_lift_low"] < 0
    assert out["NONE"]["confidence"] == "not_measurable"
    assert out["NONE"]["retail_net_lift_low"] is None
    # a caveat that does not lower the grade is still stated
    assert out["CORR"]["confidence"] == "firm"
    assert out["CORR"]["confidence_reasons"] == ["3 line(s) carry Finance's corrected discount"]


def test_mart_window_covers_the_history_and_names_its_edges():
    start, end = marts.mart_window(None)
    # Starts the evening before the history (D-6), ends with its last day: the
    # events of 2026-10-01 (D-7) are outside and counted by the mart check.
    assert start == dt.datetime(2024, 9, 30)
    assert end == dt.datetime(2026, 10, 1)
    assert marts.mart_window("2025-11") == (dt.datetime(2025, 11, 1), dt.datetime(2025, 12, 1))


def test_mart_differences_reports_every_mismatch_and_nothing_else():
    from kloudkart import quality

    expected = {"units": 10, "net_ghs": Decimal("99.50"), "order_lines": 3}
    assert quality.mart_differences(expected, {"units": 10, "net_ghs": Decimal("99.5"),
                                               "order_lines": 3}, "x") == []
    problems = quality.mart_differences(
        expected, {"units": 20, "net_ghs": Decimal("99.50")}, "orders")
    assert len(problems) == 2
    assert problems[0].startswith("orders units: expected 10")
    assert "order_lines" in problems[1]
