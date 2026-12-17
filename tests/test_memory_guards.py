"""The memory-guard check refuses a JVM whose guards are not in force."""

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
