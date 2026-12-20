"""Refuse to run unless the JVM's memory guards are really in force.

The 6 GB container is shared by Java's heap, Java's memory outside the heap
and the Python driver. Without the guards in spark-defaults.conf and kk.py,
memory outside the heap grows until the kernel kills the job, 15-20 minutes
into a full rebuild (runtime report section 5).

Spark launches Java with -XX:+IgnoreUnrecognizedVMOptions, so a misspelled
option in spark-defaults.conf is silently dropped. This module therefore reads
the values the running JVM actually uses and stops the job in its first
seconds if one is missing or different. The live values go into every run
record, next to the code version.
"""

from __future__ import annotations

import os
from decimal import Decimal

MB = 1024 * 1024

# HotSpot option name -> expected value, as the JVM reports it.
EXPECTED_JVM = {
    "MaxDirectMemorySize": str(256 * MB),
    "MaxMetaspaceSize": str(256 * MB),
    "ReservedCodeCacheSize": str(128 * MB),
    "ThreadStackSize": "512",            # KB
    "UseG1GC": "true",
}
EXPECTED_ENV = {"MALLOC_ARENA_MAX": "2"}
OFF = "spark.kk.memory_guards"           # --conf spark.kk.memory_guards=off for experiments


def size_to_bytes(text: str) -> int:
    """'4g' -> 4294967296, '3500m' -> 3670016000, '1.5g' -> 1610612736, '1024' -> 1024.

    Decimal, not float: exact for any size Spark accepts."""
    t = text.strip().lower()
    units = {"k": 1024, "m": MB, "g": 1024 * MB, "t": 1024 * 1024 * MB}
    if t and t[-1] == "b":
        t = t[:-1]
    if t and t[-1] in units:
        return int(Decimal(t[:-1]) * units[t[-1]])
    return int(t)


def problems(live: dict[str, str | None], driver_memory: str) -> list[str]:
    """What differs from the expected guards. Empty means all are in force."""
    want = {**EXPECTED_JVM, "MaxHeapSize": str(size_to_bytes(driver_memory)),
            **{f"env:{k}": v for k, v in EXPECTED_ENV.items()}}
    out = []
    for name, value in want.items():
        got = live.get(name)
        if got != value:
            out.append(f"{name} is {got!r}, expected {value!r}")
    return out


def read_live(spark) -> dict[str, str | None]:
    """The values the running driver JVM uses (not what the config file says)."""
    jvm = spark.sparkContext._jvm
    cls = jvm.java.lang.Class.forName("com.sun.management.HotSpotDiagnosticMXBean")
    bean = jvm.java.lang.management.ManagementFactory.getPlatformMXBean(cls)
    live: dict[str, str | None] = {}
    for name in [*EXPECTED_JVM, "MaxHeapSize"]:
        live[name] = str(bean.getVMOption(name).getValue())
    for name in EXPECTED_ENV:
        live[f"env:{name}"] = jvm.java.lang.System.getenv(name)
        live[f"python_env:{name}"] = os.environ.get(name)
    return live


def check(spark) -> dict[str, str | None]:
    """Stops the job if a guard is not in force; returns the live values."""
    live = read_live(spark)
    if spark.conf.get(OFF, "on") == "off":
        live["guards"] = "off (experiment)"
        return live
    # No default: Spark's own (1g) would compare the heap against a guess. The
    # project sets it in spark-defaults.conf; a run without it is misconfigured.
    driver_memory = spark.sparkContext.getConf().get("spark.driver.memory", None)
    if not driver_memory:
        raise RuntimeError("spark.driver.memory is not set, nothing was read or written. "
                           "It belongs in spark-defaults.conf (4g); start jobs with python kk.py.")
    found = problems(live, driver_memory)
    if found:
        raise RuntimeError(
            "memory guards not in force, nothing was read or written: " + "; ".join(found)
            + ". Check spark-defaults.conf (spark.driver.extraJavaOptions) and start "
            "jobs with python kk.py, which sets MALLOC_ARENA_MAX.")
    live["guards"] = "on"
    return live
