"""Writing report files so that a failed write never looks like an answer.

Every report the pipeline and the benchmarks produce goes through here: the
text is written to a temporary file in the same folder, flushed to disk, then
renamed over the target. A rename within one file system is atomic, so a
reader (or the next run) sees either the old file or the complete new one,
never half of it. This module uses the standard library only, so the host-side
tools can import it without Spark.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any


def write_text_atomic(path: Path | str, text: str) -> Path:
    """Write text to path atomically; creates the folder if needed."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    return path


def write_json_atomic(path: Path | str, obj: Any) -> Path:
    """Write obj as indented JSON (dates and decimals as strings), atomically."""
    return write_text_atomic(path, json.dumps(obj, indent=2, default=str) + "\n")
