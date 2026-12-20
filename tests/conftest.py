"""A small local Spark session for the unit tests, with the jobs' correctness settings.

Run with `python kk.py test` (after `python kk.py deps` once).

Time zone: the tables use TIMESTAMP_NTZ (Ghana's wall-clock time, which is UTC all
year), so the tests build naive datetimes on purpose. PySpark still converts a naive
datetime given for a `timestamp` column with the PROCESS's local zone, so the zone
is fixed to UTC here, before anything reads it, and cannot depend on the host.
"""

import os
import time

os.environ["TZ"] = "UTC"
time.tzset()

import glob  # noqa: E402
import sys  # noqa: E402
from pathlib import Path  # noqa: E402

import pytest  # noqa: E402

WORK = Path(__file__).resolve().parents[1]
SPARK_PY = Path(os.environ.get("SPARK_HOME", "/usr/local/spark")) / "python"
for p in [str(WORK / "src"), str(WORK / ".pylibs"), str(SPARK_PY),
          *glob.glob(str(SPARK_PY / "lib" / "py4j-*.zip"))]:
    if p not in sys.path:
        sys.path.insert(0, p)


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    from kloudkart.session import BASE

    b = SparkSession.builder.appName("kk-tests")
    for k, v in {**BASE, "spark.master": "local[2]",
                 "spark.sql.shuffle.partitions": "4",
                 "spark.eventLog.enabled": "false",
                 "spark.ui.enabled": "false",
                 "spark.driver.memory": "1g"}.items():
        b = b.config(k, v)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
