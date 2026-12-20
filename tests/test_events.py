"""Event rules, on hand-made rows that pin each data finding."""

import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import functions as F

from kloudkart import events, sources
from kloudkart.scope import arrival_window, month_bounds, next_month_start

PRODUCTS = [(10001, "Phones and Accessories")]
UTC = dt.UTC


def write(tmp_path, folder, contract, rows, name="part-00000.parquet"):
    d = tmp_path / folder
    d.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=contract.arrow), d / name)


def clickstream(tmp_path):
    return sources.discover(tmp_path / "clickstream", "clickstream")


def ev(**kw):
    row = {"event_id": "E1", "session_id": "S1", "customer_id": None, "product_id": 10001,
               "event_type": "page_view", "device": "android", "city": "Accra", "referrer": "direct",
               "order_id": None}
    row.update(kw)
    return row


def platform_ev(**kw):
    row = ev(event_type="view", customer_id=1, price_pesewas=100, app_version=None,
             event_ts=dt.datetime(2025, 8, 1, 9, tzinfo=UTC))
    row.update(kw)
    return row


def products(spark):
    return spark.createDataFrame(PRODUCTS, "product_id int, category string")


def test_both_platforms_map_to_one_shape(spark, tmp_path):
    ts = dt.datetime(2025, 3, 1, 12, 0)
    write(tmp_path, "clickstream/year=2025/month=03", sources.CLICKSTREAM_LEGACY, [
        ev(event_id="E1", event_type="page_view", event_ts=ts, price_ghs=10.5),
        ev(event_id="E2", event_type="cart_add", event_ts=ts, price_ghs=10.5)])
    write(tmp_path, "clickstream/ingest_date=2025-08-01", sources.CLICKSTREAM_PLATFORM, [
        platform_ev(event_id="ev3", event_type="view", customer_id=0, price_pesewas=1050,
                    app_version="5.4.4"),
        platform_ev(event_id="ev4", event_type="add_to_cart", customer_id=42,
                    price_pesewas=1999)])
    got = {r.event_id: r for r in events.read_events(spark, clickstream(tmp_path)).collect()}
    assert got["E1"].event_type == "view" and got["ev3"].event_type == "view"
    assert got["E2"].event_type == "cart_add" and got["ev4"].event_type == "cart_add"
    # pesewas to cedis, exact decimals
    assert got["ev3"].price_ghs == Decimal("10.50") and got["ev4"].price_ghs == Decimal("19.99")
    # anonymous: NULL on legacy, 0 on platform, NULL everywhere after mapping
    assert got["E1"].customer_id is None and got["ev3"].customer_id is None
    assert got["ev4"].customer_id == 42
    # a naive legacy timestamp is Ghana local time = UTC: the clock reading is unchanged
    assert got["E1"].event_ts == ts
    # file lineage comes from the checked file list
    assert got["E1"].arrival_partition == "2025-03"
    assert got["E1"].source_file == "clickstream/year=2025/month=03/part-00000.parquet"
    assert got["ev3"].arrival_partition == "2025-08-01"
    assert {got["E1"].file_seq, got["ev3"].file_seq} == {0, 1}


def test_unknown_event_type_is_quarantined_not_dropped(spark, tmp_path):
    write(tmp_path, "clickstream/ingest_date=2025-08-01", sources.CLICKSTREAM_PLATFORM,
          [platform_ev(event_type="product_view")])
    df = events.add_reject_reason(events.read_events(spark, clickstream(tmp_path)),
                                  products(spark))
    assert df.first().reject_reason == "unknown_event_type"


def test_event_cannot_happen_after_it_arrived(spark, tmp_path):
    write(tmp_path, "clickstream/ingest_date=2025-08-01", sources.CLICKSTREAM_PLATFORM,
          [platform_ev(event_ts=dt.datetime(2025, 8, 2, 0, 0, 1, tzinfo=UTC))])
    df = events.add_reject_reason(events.read_events(spark, clickstream(tmp_path)),
                                  products(spark))
    assert df.first().reject_reason == "event_after_its_arrival"


# ------------------------------------------------------------ duplicates
COLS = ("event_id string, event_ts timestamp, event_type string, session_id string, "
        "customer_id bigint, product_id int, price_ghs decimal(12,2), device string, "
        "city string, referrer string, order_id string, arrival_partition string, "
        "source_file string, file_seq int, reject_reason string, period_month string")
TS = dt.datetime(2026, 2, 10, 10)
PAYLOAD = ("s-1", None, 1, Decimal("1.00"), "ios", "Accra", "direct", None)


def row(event_id, arrival, file, seq, reason=None, month="2026-02", price=None):
    payload = PAYLOAD if price is None else PAYLOAD[:3] + (price,) + PAYLOAD[4:]
    return (event_id, TS, "view") + payload + (arrival, file, seq, reason, month)


def test_scan_counts_every_row_and_finds_in_scope_duplicates(spark):
    rows = [
        row("ev1", "2026-02-16", "f2", 1),
        row("ev1", "2026-02-10", "f1", 0),
        row("ev2", "2026-02-10", "f1", 0),
        # rejected rows are counted but never treated as duplicates, even if repeated
        row("ev3", "2026-02-10", "f1", 0, reason="missing_product"),
        row("ev3", "2026-02-16", "f2", 1, reason="missing_product"),
        # another month, outside a 2026-02 run: counted, not de-duplicated
        row("ev4", "2026-03-01", "f3", 2, month="2026-03"),
        row("ev4", "2026-03-02", "f4", 3, month="2026-03"),
    ]
    df = spark.createDataFrame(rows, COLS)
    counts, dups = events.split_event_keys(
        events.scan_event_keys(df, F.col("period_month") == "2026-02").localCheckpoint())
    by_key = {(r["period_month"], r["reject_reason"]): r["count"] for r in counts}
    assert by_key == {("2026-02", None): 3, ("2026-02", "missing_product"): 2,
                      ("2026-03", None): 2}
    assert sum(by_key.values()) == len(rows)
    assert [tuple(r) for r in dups.collect()] == [("ev1", 0, 2, 1)]


def test_scan_measures_lateness_of_every_row_read(spark):
    """A month run must see a late arrival of another month, not only its own rows."""
    rows = [
        row("ev1", "2026-02-12", "f1", 0),                      # 2 days late, in scope
        row("ev2", "2026-02-23", "f2", 1, month="2026-01"),     # 13 days late, other month
        row("ev3", "2026-04-01", "f3", 2, reason="missing_product"),  # rejected: not measured
        row("ev4", "2026-02", "f4", 3),                         # legacy monthly folder: not measured
    ]
    df = spark.createDataFrame(rows, COLS)
    counts, _ = events.split_event_keys(
        events.scan_event_keys(df, F.col("period_month") == "2026-02").localCheckpoint())
    late = {(r["period_month"], r["reject_reason"]): r["max_days_late"] for r in counts}
    assert late == {("2026-02", None): 2, ("2026-01", None): 13,
                    ("2026-02", "missing_product"): None}


def test_keyed_and_window_dedupe_keep_the_same_rows(spark):
    df = spark.createDataFrame([
        row("ev1", "2026-02-16", "clickstream/ingest_date=2026-02-16/part-00001-resend.parquet", 1),
        row("ev1", "2026-02-10", "clickstream/ingest_date=2026-02-10/part-00000.parquet", 0),
        row("ev2", "2026-02-10", "clickstream/ingest_date=2026-02-10/part-00000.parquet", 0),
    ], COLS)
    _, dups = events.split_event_keys(events.scan_event_keys(df, F.lit(True)).localCheckpoint())
    keyed = events.drop_duplicates(df, dups)
    window = events.drop_duplicates_window(df)
    cols = window.columns
    assert sorted(map(tuple, keyed.select(*cols).collect())) == \
        sorted(map(tuple, window.collect()))
    kept = {r.event_id: r for r in keyed.collect()}
    assert kept["ev1"].arrival_partition == "2026-02-10" and kept["ev1"].copies_received == 2
    assert kept["ev2"].copies_received == 1


def test_hashed_key_keeps_and_quarantines_the_same_rows_as_the_id(spark):
    first = "clickstream/ingest_date=2026-02-10/part-00000.parquet"
    resend = "clickstream/ingest_date=2026-02-16/part-00001-resend.parquet"
    df = spark.createDataFrame([row("ev1", "2026-02-10", first, 0),
                                row("ev1", "2026-02-16", resend, 1),
                                row("ev2", "2026-02-10", first, 0),
                                row("ev3", "2026-02-11", first, 0)], COLS)
    out = {}
    for mode in ("id", "hash"):
        _, dups = events.split_event_keys(
            events.scan_event_keys(df, F.lit(True), mode).localCheckpoint())
        kept = events.drop_duplicates(df, dups, mode)
        copies = events.duplicate_copies(df, dups, mode)
        out[mode] = (sorted(map(tuple, kept.collect())), sorted(map(tuple, copies.collect())))
    assert out["hash"] == out["id"]
    assert len(out["id"][0]) == 3 and len(out["id"][1]) == 1


@pytest.mark.parametrize("dedupe", ["keyed", "window"])
def test_conflicting_copies_stop_the_job(spark, dedupe):
    df = spark.createDataFrame([row("ev1", "2026-02-10", "f1", 0),
                                row("ev1", "2026-02-16", "f2", 1, price=Decimal("9.99"))], COLS)
    with pytest.raises(Exception, match="conflicting duplicate"):
        if dedupe == "keyed":
            _, dups = events.split_event_keys(
                events.scan_event_keys(df, F.lit(True)).localCheckpoint())
            events.check_copies_agree(df, dups).collect()
        else:
            events.drop_duplicates_window(df).collect()


# ------------------------------------------------------------ helpers
def test_arrival_window_covers_lateness():
    first, last, legacy = arrival_window("2026-01")
    assert first == "2026-01-01" and last == "2026-02-11"
    assert legacy == {"2026-01", "2026-02"}


def test_december_rolls_into_january():
    assert next_month_start(2025, 12) == dt.date(2026, 1, 1)
    assert next_month_start(2026, 1) == dt.date(2026, 2, 1)
    assert month_bounds("2025-12") == (dt.datetime(2025, 12, 1), dt.datetime(2026, 1, 1))
    first, last, legacy = arrival_window("2025-12")
    assert (first, last, legacy) == ("2025-12-01", "2026-01-11", {"2025-12", "2026-01"})


def test_relative_source_paths():
    assert events.relative_path("file:/home/jovyan/data/history/clickstream/year=2025/month=03/"
                                "part-00000.parquet") == \
        "clickstream/year=2025/month=03/part-00000.parquet"
    assert events.relative_path("/x/orders/export_date=2026-01-05/part-00000.parquet") == \
        "orders/export_date=2026-01-05/part-00000.parquet"


def test_dropped_duplicate_copy_is_quarantined_not_lost(spark):
    first = "clickstream/ingest_date=2026-02-10/part-00000.parquet"
    resend = "clickstream/ingest_date=2026-02-16/part-00001-resend.parquet"
    rows = [row("ev1", "2026-02-10", first, 0),
            row("ev1", "2026-02-16", resend, 1),
            row("ev2", "2026-02-10", first, 0)]
    df = spark.createDataFrame(rows, COLS)
    _, dups = events.split_event_keys(events.scan_event_keys(df, F.lit(True)).localCheckpoint())
    kept = events.drop_duplicates(df, dups).count()
    named = dups.withColumn("kept_source_file", F.lit(first))
    copies = events.duplicate_copies(df, named).collect()
    # every raw row is either curated or quarantined, never both, never neither
    assert kept + len(copies) == len(rows)
    assert [(c.event_id, c.source_file) for c in copies] == [("ev1", resend)]
    assert copies[0].reject_reason == "duplicate_event_copy"
    assert copies[0].copies_received == 2 and copies[0].kept_source_file == first


def _file(part, name):
    return sources.SourceFile(path=f"/data/clickstream/ingest_date={part}/{name}",
                              source="clickstream", contract="clickstream/platform",
                              num_rows=1, size_bytes=1, mtime=0.0, partition=part)


def test_only_files_holding_copies_are_read_again(spark):
    files = [_file("2026-02-16", "part-00001-resend.parquet"),
             _file("2026-02-10", "part-00000.parquet"),
             _file("2026-02-11", "part-00000.parquet")]
    # file_seq: 0 = 02-10, 1 = 02-11, 2 = 02-16 (arrival order)
    two = spark.createDataFrame([("ev1", 0, 2, 2)],
                                "event_id string, keep_seq int, copies_received int, last_seq int")
    # the kept copy's file (02-10) and the dropped copy's file (02-16), nothing else
    assert [f.partition for f in events.files_holding_copies(files, two)] == \
        ["2026-02-10", "2026-02-16"]
    # a third copy could be in any file between the first and the last: read them all
    three = spark.createDataFrame([("ev1", 0, 3, 2)],
                                  "event_id string, keep_seq int, copies_received int, last_seq int")
    assert len(events.files_holding_copies(files, three)) == 3
    none = two.limit(0)
    assert events.files_holding_copies(files, none) == []


def test_identical_copies_pass_the_content_check(spark):
    df = spark.createDataFrame([row("ev1", "2026-02-10", "f1", 0),
                                row("ev1", "2026-02-16", "f2", 1),
                                row("ev2", "2026-02-10", "f1", 0)], COLS)
    _, dups = events.split_event_keys(events.scan_event_keys(df, F.lit(True)).localCheckpoint())
    assert events.check_copies_agree(df, dups).count() == 1
