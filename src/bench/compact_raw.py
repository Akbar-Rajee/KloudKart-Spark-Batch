"""Merge the clickstream's small raw files into one file per arrival folder.

The test ADR-001 left open: DuckDB was killed on every copy of the history,
from 2 % to 100 %, within 25-35 s, while one query held all ~9,230 raw files
open. This step merges each arrival folder's files (about 20 each) into one
file, so the DuckDB build reads about 460 files instead. In production it would
run once per folder, when the folder is complete.

Nothing is lost or changed:
* every file is checked against its contract first (the same code as the
  pipeline), and a folder is merged per contract, so column types stay as
  exported;
* every row keeps the path of the file it came from (`source_file`), so the
  rule "the first-arriving copy wins" (ADR-003) decides exactly as before;
* rows written are checked against the footers' row counts, folder by folder,
  and the run stops at the first difference;
* each merged file is written to a temporary name and renamed when complete.

    python compact_raw.py --data /home/jovyan/data/history \
        --out /home/jovyan/data/history_compacted --threads 4 --memory-limit 3GB

Order exports are not merged: there are only 25 files.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import shutil
import sys
import time
from collections import defaultdict
from pathlib import Path

# Plain Python in the container: same path set-up as duckdb_pipeline.py.
WORK = Path(__file__).resolve().parents[2]
SPARK_PY = Path(os.environ.get("SPARK_HOME", "/usr/local/spark")) / "python"
sys.path[:0] = [str(WORK / "src"), str(WORK / ".pylibs"), str(SPARK_PY),
                *glob.glob(str(SPARK_PY / "lib" / "py4j-*.zip"))]

import duckdb  # noqa: E402  (needs the path above)

from bench.cli import duckdb_size  # noqa: E402  (needs the path above)
from kloudkart import config as C  # noqa: E402  (needs the path above)
from kloudkart import sources  # noqa: E402  (needs the path above)
from kloudkart.files import write_json_atomic  # noqa: E402  (needs the path above)


def slug(contract: str) -> str:
    """clickstream/legacy -> clickstream_legacy (one output folder per contract)."""
    return contract.replace("/", "_")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True, type=Path)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--memory-limit", type=duckdb_size, default="3GB")
    ns = ap.parse_args()
    t0 = time.time()

    s = C.Settings(data_root=ns.data, env="bench", evidence_dir=Path("/tmp"))
    files = sources.discover(s.clickstream_dir, "clickstream")   # stops on a contract breach
    t_contracts = round(time.time() - t0, 2)

    groups: dict[tuple[str, str], list[sources.SourceFile]] = defaultdict(list)
    for f in files:
        groups[(f.contract, f.partition)].append(f)

    if ns.out.exists():
        shutil.rmtree(ns.out)
    con = duckdb.connect()
    con.execute(f"SET memory_limit = '{ns.memory_limit}'")
    con.execute(f"SET threads = {ns.threads}")
    con.execute("SET preserve_insertion_order = false")

    rows_in = rows_out = 0
    for (contract, partition), group in sorted(groups.items()):
        folder = ns.out / "clickstream" / slug(contract)
        folder.mkdir(parents=True, exist_ok=True)
        dest = folder / f"{partition}.parquet"
        tmp = folder / f".{partition}.parquet.tmp"
        paths = "[" + ",".join(f"'{f.path}'" for f in sorted(group, key=lambda g: g.path)) + "]"
        con.execute(f"""
            COPY (SELECT * EXCLUDE (filename), filename AS source_file
                  FROM read_parquet({paths}, filename=true))
            TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)""")
        expected = sum(f.num_rows for f in group)
        written = con.execute(f"SELECT count(*) FROM read_parquet('{tmp}')").fetchone()[0]
        if written != expected:
            tmp.unlink()
            print(f"STOPPED: {contract} {partition}: {written} rows written, "
                  f"{expected} in the footers", file=sys.stderr)
            return 1
        tmp.rename(dest)
        rows_in += expected
        rows_out += written

    seconds = round(time.time() - t0, 1)
    doc = {"data": str(ns.data), "out": str(ns.out), "seconds": seconds,
           "contracts_seconds": t_contracts, "files_in": len(files), "files_out": len(groups),
           "rows_in": rows_in, "rows_out": rows_out,
           "bytes_in": sum(f.size_bytes for f in files),
           "bytes_out": sum(p.stat().st_size for p in ns.out.rglob("*.parquet")),
           "threads": ns.threads, "memory_limit": ns.memory_limit, "duckdb": duckdb.__version__}
    write_json_atomic(ns.out / "compaction.json", doc)
    print(json.dumps(doc, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
