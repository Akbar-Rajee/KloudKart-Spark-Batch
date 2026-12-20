"""The bench tools' small helpers, and the command line's registry and whitelists."""

import argparse
from decimal import Decimal

import pytest

from bench.cli import duckdb_size
from bench.compare_promo import value
from main import JOB_MODULE_NAMES, JOB_MODULES, parser


def test_an_empty_cell_is_missing_not_zero():
    assert value("") is None
    assert value(None) is None
    assert value("0") == Decimal("0")
    assert value(12.5) == Decimal("12.5")


def test_every_job_module_registers_once():
    assert len(JOB_MODULES) == len(set(JOB_MODULE_NAMES))
    commands = parser()._subparsers._group_actions[0].choices
    for name in ("rebuild", "month", "rollback", "layout", "skew", "scale"):
        assert name in commands


def test_rollback_tables_are_whitelisted():
    with pytest.raises(SystemExit):   # argparse refuses a table name it does not know
        parser().parse_args(["rollback", "--tag", "x", "--tables", "events; DROP TABLE y"])
    args = parser().parse_args(["rollback", "--tag", "corrections-before", "--tables", "order_lines"])
    assert args.tables == ["order_lines"]


def test_duckdb_sizes_are_checked_before_reaching_sql():
    assert duckdb_size("1500MB") == "1500MB"
    assert duckdb_size("2.5GiB") == "2.5GiB"
    for bad in ("3GB'; DROP TABLE x; --", "lots", "3 GB", ""):
        with pytest.raises(argparse.ArgumentTypeError):
            duckdb_size(bad)
