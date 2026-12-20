"""The memory-guard check refuses a JVM whose guards are not in force."""

from decimal import Decimal

import pytest

from kloudkart import memory_guards as g

GOOD = {**g.EXPECTED_JVM, "MaxHeapSize": str(4 * 1024**3), "env:MALLOC_ARENA_MAX": "2"}


def test_all_guards_in_force_passes():
    assert g.problems(GOOD, "4g") == []


def test_misspelled_option_shows_as_default_and_is_refused():
    # a typo is ignored by Java, so the option keeps its default (0 = unlimited)
    found = g.problems({**GOOD, "MaxDirectMemorySize": "0"}, "4g")
    assert len(found) == 1 and found[0].startswith("MaxDirectMemorySize")


def test_missing_allocator_limit_and_wrong_heap_are_refused():
    found = g.problems({**GOOD, "env:MALLOC_ARENA_MAX": None}, "3500m")
    assert {f.split(" ")[0] for f in found} == {"MaxHeapSize", "env:MALLOC_ARENA_MAX"}


def test_sizes():
    assert g.size_to_bytes("4g") == 4 * 1024**3
    assert g.size_to_bytes("256m") == 256 * 1024**2
    assert g.size_to_bytes("512") == 512
    # exact, not float: a fractional size and a very large one keep every byte
    assert g.size_to_bytes("1.5g") == 3 * 1024**3 // 2
    assert g.size_to_bytes("8191.999999999t") == int(Decimal("8191.999999999") * 1024**4)


class _Conf:
    def __init__(self, values: dict[str, str]):
        self.values = values

    def get(self, key: str, default=None):
        return self.values.get(key, default)


class _Context:
    def __init__(self, driver_conf: dict[str, str]):
        self._conf = _Conf(driver_conf)

    def getConf(self) -> _Conf:  # noqa: N802 - the name SparkContext uses
        return self._conf


class _Spark:
    """Just enough of a SparkSession for check(): its conf and the driver's settings."""

    def __init__(self, driver_conf: dict[str, str]):
        self.conf = _Conf({})
        self.sparkContext = _Context(driver_conf)


def test_missing_driver_memory_is_refused(monkeypatch):
    monkeypatch.setattr(g, "read_live", lambda _spark: dict(GOOD))
    with pytest.raises(RuntimeError, match="spark.driver.memory is not set"):
        g.check(_Spark({}))
    assert g.check(_Spark({"spark.driver.memory": "4g"}))["guards"] == "on"
