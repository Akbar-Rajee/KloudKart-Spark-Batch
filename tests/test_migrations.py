"""M006: a partition change on an existing Iceberg table rewrites nothing."""

from types import SimpleNamespace

from kloudkart.migrations import m006_hourly_monthly_partitions, partition_fields


def test_partition_change_is_metadata_only_and_new_writes_use_it(spark, tmp_path):
    spark.conf.set("spark.sql.catalog.kktest", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.kktest.type", "hadoop")
    spark.conf.set("spark.sql.catalog.kktest.warehouse", str(tmp_path / "wh"))
    t = "kktest.marts.hourly_activity"
    spark.sql(f"""CREATE TABLE {t} (hour_start TIMESTAMP, category STRING,
                  views BIGINT, net_ghs DECIMAL(28,2))
                  USING iceberg PARTITIONED BY (years(hour_start))""")
    spark.sql(f"""INSERT INTO {t} VALUES
        (TIMESTAMP'2024-11-29 10:00:00', 'ALL', 5, 10.50),
        (TIMESTAMP'2025-03-01 09:00:00', 'ALL', 7, 20.25),
        (TIMESTAMP'2026-09-30 23:00:00', 'ALL', 1, 1.00)""")
    s = SimpleNamespace(table=lambda name: f"kktest.marts.{name}")

    out = m006_hourly_monthly_partitions(spark, s, "run-test")

    assert out["spec_before"] == ["years(hour_start)"]
    assert out["spec_after"] == ["months(hour_start)"]
    assert out["main_snapshot_after"] == out["main_snapshot_before"]   # no new snapshot
    assert out["files_by_spec_after"] == out["files_by_spec_before"]   # nothing rewritten
    assert list(out["files_by_spec_after"]) == ["0"]                   # all still yearly
    assert out["rows_net_views_after"] == ["3", "31.75", "13"]

    # A new write lands in the monthly spec; old files stay as they were.
    spark.sql(f"INSERT INTO {t} VALUES (TIMESTAMP'2025-03-02 09:00:00', 'ALL', 2, 4.00)")
    specs = {r[0]: r[1] for r in spark.sql(
        f"SELECT spec_id, count(*) FROM {t}.files GROUP BY spec_id").collect()}
    assert specs == {0: 3, 1: 1}
    # Pruning works across both specs: March 2025 reads both of its rows.
    march = spark.sql(f"""SELECT sum(views) FROM {t} WHERE hour_start >= TIMESTAMP'2025-03-01'
                          AND hour_start < TIMESTAMP'2025-04-01'""").first()[0]
    assert march == 9

    assert m006_hourly_monthly_partitions(spark, s, "run-test") == \
        {"skipped": "already partitioned by months(hour_start)"}
    assert partition_fields(spark, t) == ["months(hour_start)"]
