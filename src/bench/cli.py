"""Argument types shared by the stand-alone bench scripts."""

from __future__ import annotations

import argparse
import re

# DuckDB's SET takes no bound parameters, so a size is checked against this
# pattern before it is written into the statement.
_DUCKDB_SIZE = re.compile(r"\d+(\.\d+)?(B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)")


def duckdb_size(text: str) -> str:
    """A DuckDB memory or disk size such as 1500MB or 8GB; anything else is refused."""
    if not _DUCKDB_SIZE.fullmatch(text):
        raise argparse.ArgumentTypeError(f"expected a size such as 1500MB or 8GB, got {text!r}")
    return text
