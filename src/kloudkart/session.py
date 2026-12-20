"""Creating the SparkSession, with named tuning profiles.

spark-defaults.conf only sets up Iceberg, the catalog, driver memory and event
logs. Performance settings live here as profiles, so each tuning step in the
runtime report can be run again with `--profile <name>`.

Settings that affect results (time zone, ANSI mode, no schema merging) are the
same in every profile. A tuning step can change how long a run takes, never
its answer.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

# Used by every session, whatever the profile.
BASE = {
    # Ghana is on GMT all year (UTC+0, no daylight saving), so local time and
    # UTC are the same. Fixing the session to UTC makes sure the container's
    # own time zone can never shift a naive timestamp.
    "spark.sql.session.timeZone": "UTC",
    # Fail on overflow or a bad cast instead of quietly returning NULL.
    "spark.sql.ansi.enabled": "true",
    # Never merge or infer schemas from raw files.
    "spark.sql.parquet.mergeSchema": "false",
    "spark.sql.sources.partitionColumnTypeInference.enabled": "false",
    "spark.sql.parquet.inferTimestampNTZ.enabled": "true",
    # The container is the cluster: 4 CPUs, local mode.
    "spark.master": "local[4]",
    "spark.ui.showConsoleProgress": "false",
    # Python workers can import the pipeline package (src/). There are no
    # Python UDFs, so this is only a safety net.
    "spark.executorEnv.PYTHONPATH": str(Path(__file__).resolve().parents[1]),   # src/
}

PROFILES: dict[str, dict[str, str]] = {
    # Spark 4.1 out of the box (adaptive execution is on by default).
    "default": {},
    # Tuning step 2: adaptive execution off, to see what it is worth.
    "no_aqe": {
        "spark.sql.adaptive.enabled": "false",
    },
    # Tuning step 3: still no adaptive execution, but shuffle partitions sized
    # by hand for 4 cores.
    "partitions_only": {
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.shuffle.partitions": "48",
    },
    # The production profile. Each setting is measured in the runtime report
    # (section 3). Skew handling is explained in ADR-004.
    "tuned": {
        "spark.sql.adaptive.enabled": "true",
        # No UDFs and no caching of large data, so sorts and aggregations can
        # have more of the heap than the 0.6 default.
        "spark.memory.fraction": "0.75",
        # zstd shuffle and spill files are about half the size of lz4 ones.
        # This matters on a laptop disk.
        "spark.io.compression.codec": "zstd",
        # Start with enough partitions that none spills, then let adaptive
        # execution merge the small ones.
        "spark.sql.shuffle.partitions": "64",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        # 32m, not 128m (2026-12-16, evidence/stages/opt-*.md): merging to
        # 128 MB left the duplicate-key stage with 4 tasks that spilled
        # 0.41 GB on the 25 % copy (1.62 GB in 13 tasks at full scale);
        # 32 MB gives it 16 tasks and no spill, and 30 % less CPU time.
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "32m",
        "spark.sql.adaptive.coalescePartitions.minPartitionSize": "16m",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        # The catalogue and the promotion calendar are always broadcast.
        "spark.sql.autoBroadcastJoinThreshold": "32m",
        # The jobs pass an explicit list of about 9,200 files. Above this
        # threshold Spark lists them with a distributed job, one task per file,
        # which took minutes. Below it the driver checks them itself.
        "spark.sql.sources.parallelPartitionDiscovery.threshold": "100000",
        # Thousands of tiny micro-batch files: pack many into one read task.
        "spark.sql.files.maxPartitionBytes": "128m",
        "spark.sql.files.openCostInBytes": "1m",
        "spark.sql.iceberg.vectorization.enabled": "true",
        "spark.sql.parquet.columnarReaderBatchSize": "4096",
    },
}


def build_session(app_name: str, profile: str = "tuned",
                  overrides: dict[str, str] | None = None) -> SparkSession:
    if profile not in PROFILES:
        raise ValueError(f"unknown profile {profile!r}; choose from {sorted(PROFILES)}")
    builder = SparkSession.builder.appName(app_name)
    for key, value in {**BASE, **PROFILES[profile], **(overrides or {})}.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def parse_overrides(pairs: list[str] | None) -> dict[str, str]:
    """Turn --conf key=value arguments into a dict."""
    out = {}
    for pair in pairs or []:
        key, sep, value = pair.partition("=")
        if not key or not sep:
            raise ValueError(f"--conf expects key=value, got {pair!r}")
        out[key.strip()] = value.strip()
    return out
