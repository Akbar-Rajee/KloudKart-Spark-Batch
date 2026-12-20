"""Entry point for every Spark job. kk.py calls it through spark-submit:

    spark-submit /home/jovyan/work/src/main.py <command> [options]

spark-submit puts this file's folder (src/) on the Python path, so the
kloudkart and bench packages import without packaging. Executors get the same
path from spark.executorEnv.PYTHONPATH (src/kloudkart/session.py).
"""

from __future__ import annotations

import argparse
import importlib
import re
import sys
import traceback

from kloudkart import config as C
from kloudkart.migrations import MigrationsPending
from kloudkart.runs import (
    EXIT_NEEDS_A_PERSON,
    EXIT_RETRY_LATER,
    DataQualityFailure,
    DiskSpaceGuard,
    InputNotFound,
    PipelineLocked,
)
from kloudkart.session import PROFILES
from kloudkart.sources import SchemaContractViolation

# The one list of job modules: each registers its own sub-command(s). Adding a
# job means adding its module here, nowhere else.
JOB_MODULE_NAMES = (
    "kloudkart.jobs.build", "kloudkart.jobs.maintenance", "kloudkart.jobs.rollback",
    "kloudkart.jobs.status", "kloudkart.jobs.profile", "kloudkart.jobs.impact",
    "kloudkart.jobs.iceberg_evidence",
    "bench.layout", "bench.skew", "bench.scale", "bench.partition_evolution",
)
JOB_MODULES = tuple(importlib.import_module(name) for name in JOB_MODULE_NAMES)


def month_arg(value: str) -> str:
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", value):
        raise argparse.ArgumentTypeError(f"expected YYYY-MM, got {value!r}")
    first, last = f"{C.HISTORY_START:%Y-%m}", f"{C.HISTORY_END:%Y-%m}"
    if not first <= value <= last:
        # Outside the history there is nothing to reprocess, and the empty
        # month would only fail later with a misleading message.
        raise argparse.ArgumentTypeError(
            f"{value} is outside the history ({first} to {last})")
    return value


def parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--profile", default="tuned", choices=sorted(PROFILES),
                        help="Spark settings profile (src/kloudkart/session.py); default tuned")
    common.add_argument("--conf", action="append", metavar="KEY=VALUE",
                        help="extra Spark setting for this run, for a tuning test")
    ap = argparse.ArgumentParser(prog="main.py", description="KloudKart Spark jobs")
    sub = ap.add_subparsers(dest="command", required=True)
    for module in JOB_MODULES:
        module.register(sub, common, month_arg)
    return ap


def exit_code(exc: BaseException) -> int:
    """75: try again later (lock held, disk full). 65: the data needs a person
    (a check, a contract or a comparison failed; a re-run fails the same way).
    1: anything else. runbooks/recovery.md section 1 lists them."""
    marked = getattr(exc, "kk_exit_code", None)
    if isinstance(marked, int):
        return marked
    if isinstance(exc, PipelineLocked | DiskSpaceGuard):
        return EXIT_RETRY_LATER
    if isinstance(exc, DataQualityFailure | SchemaContractViolation | MigrationsPending
                  | InputNotFound):
        return EXIT_NEEDS_A_PERSON
    return 1


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        return args.func(args) or 0
    except SystemExit:
        raise
    except Exception as exc:
        # A RunContext prints the traceback itself; an error before or outside
        # one (session start, memory guard, lock) would otherwise show none.
        if not getattr(exc, "kk_reported", False):
            traceback.print_exc()
        code = exit_code(exc)
        print(f"\nFAILED (exit {code}): {type(exc).__name__}: {exc}", file=sys.stderr)
        return code


if __name__ == "__main__":
    sys.exit(main())
