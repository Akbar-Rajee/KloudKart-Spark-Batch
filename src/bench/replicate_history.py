"""Write a stored copy of the raw history at N times the volume, for a full rebuild at 3x.

    python src/bench/replicate_history.py --src /home/jovyan/data/history \
        --out /home/jovyan/data/history_x3 --replicas 3

The supplied generator stops at --scale 2.0 and must be run as shipped, so
three times the volume is made from today's history, with the same rule as
src/bench/scale.py: every raw row comes out `replicas` times, and copies after
the first get `#<copy>` on event_id, session_id and order_id (copy 0 keeps the
original ids). Events the platform re-sent stay duplicates inside each copy,
and every order line keeps its re-export, so the expected duplicate counts are
exactly `replicas` times the 1x counts. Finance's corrections are copied the
same way, so each copy's corrections still find their order lines. The
product and promotion files are the same at any volume and are copied as is.

Each output file keeps its arrival folder, its columns, their types and its
compression; copies are named `<file>-c<copy>.parquet` beside the original.
The source folder is only read. An existing output folder is refused.

The copy is deterministic (no randomness, so no seed): the same source gives
the same rows. It is recorded beside the data in `_replica_manifest.json`
(source, replicas, method, file and row counts) and `_replica_checksums.sha256`
(one SHA-256 per output file, `sha256sum -c` format). For a copy made before
the manifest existed: `--manifest-only --src ... --out <existing copy>`.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import shutil
import sys
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ID_COLUMNS = ("event_id", "session_id", "order_id")


def suffixed(table: pa.Table, copy: int) -> pa.Table:
    """The table with '#<copy>' added to every id column it has (nulls stay null)."""
    for name in ID_COLUMNS:
        i = table.schema.get_field_index(name)
        if i < 0:
            continue
        col = table.column(i)
        new = pc.binary_join_element_wise(col, pa.scalar(f"#{copy}"), "")
        table = table.set_column(i, table.schema.field(i), new.cast(col.type))
    return table


def file_codec(pf: pq.ParquetFile, src: Path) -> str:
    """The one compression codec of every row group and column; refuses a mix."""
    md = pf.metadata
    codecs = {md.row_group(g).column(c).compression.lower()
              for g in range(md.num_row_groups) for c in range(md.num_columns)}
    if len(codecs) > 1:
        raise ValueError(f"{src}: mixed compression {sorted(codecs)}; a copy would not keep it")
    return codecs.pop() if codecs else "zstd"     # a file with no row groups: the generator's codec


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def write_manifest(src: Path, out: Path, replicas: int, seconds: float | None) -> dict:
    """Counts and checksums of the copy, written beside it (temp file, then rename)."""
    files = sorted(p for p in out.rglob("*") if p.is_file() and not p.name.startswith("_replica_"))
    lines, rows = [], {"clickstream": 0, "orders": 0}
    for p in files:
        rel = p.relative_to(out).as_posix()
        lines.append(f"{sha256_of(p)}  {rel}")
        top = rel.split("/", 1)[0]
        if p.suffix == ".parquet" and top in rows:
            rows[top] += pq.ParquetFile(p).metadata.num_rows
    with (out / "corrections/finance_corrections.csv").open(newline="", encoding="utf-8") as fh:
        corrections = sum(1 for _ in csv.reader(fh)) - 1
    sums = out / "_replica_checksums.sha256"
    tmp = sums.with_suffix(".tmp")
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    tmp.replace(sums)
    manifest = {"source": str(src), "replicas": replicas,
                "method": "deterministic: copy c > 0 appends '#c' to event_id, session_id and "
                          "order_id; no randomness, no seed",
                "written_at_utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
                "seconds": seconds, "files": len(files), "rows": rows,
                "corrections_rows": corrections,
                "checksums_file": sums.name, "checksums_sha256": sha256_of(sums)}
    mf = out / "_replica_manifest.json"
    tmp = mf.with_suffix(".tmp")
    tmp.write_text(json.dumps(manifest, indent=1) + "\n", encoding="utf-8", newline="\n")
    tmp.replace(mf)
    return manifest


def copy_parquet(src: Path, dst_dir: Path, replicas: int) -> int:
    """Write the original and its copies; returns the rows written."""
    pf = pq.ParquetFile(src)
    table = pf.read()                      # the file's own columns, no partition inference
    codec = file_codec(pf, src)
    dst_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst_dir / src.name)  # copy 0: the original bytes
    for c in range(1, replicas):
        pq.write_table(suffixed(table, c), dst_dir / f"{src.stem}-c{c}.parquet", compression=codec)
    return table.num_rows * replicas


def copy_corrections(src: Path, dst: Path, replicas: int) -> int:
    with src.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.reader(fh))
    header, body = rows[0], rows[1:]
    oid = header.index("order_id")
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_suffix(".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(header)
        for c in range(replicas):
            for r in body:
                r2 = list(r)
                if c and r2[oid]:
                    r2[oid] = f"{r2[oid]}#{c}"
                w.writerow(r2)
    tmp.replace(dst)
    return len(body) * replicas


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--src", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--replicas", type=int, default=3)
    ap.add_argument("--manifest-only", action="store_true",
                    help="write the manifest and checksums of an existing copy, change nothing else")
    a = ap.parse_args()
    if a.manifest_only:
        if not a.out.is_dir():
            sys.exit(f"{a.out} is not an existing copy")
        print(json.dumps(write_manifest(a.src, a.out, a.replicas, None), indent=1))
        return 0
    if a.out.exists():
        sys.exit(f"{a.out} exists: refusing to overwrite it")
    t0 = time.time()
    rows = {"clickstream": 0, "orders": 0}
    for source in rows:
        files = sorted((a.src / source).rglob("*.parquet"))
        for n, f in enumerate(files, 1):
            rows[source] += copy_parquet(f, a.out / f.parent.relative_to(a.src), a.replicas)
            if n % 1000 == 0:
                print(f"{source}: {n}/{len(files)} files, {time.time() - t0:.0f} s", flush=True)
    corr = copy_corrections(a.src / "corrections/finance_corrections.csv",
                            a.out / "corrections/finance_corrections.csv", a.replicas)
    shutil.copytree(a.src / "reference", a.out / "reference")
    write_manifest(a.src, a.out, a.replicas, round(time.time() - t0, 1))
    print(f"done in {time.time() - t0:.0f} s: clickstream {rows['clickstream']:,} rows, "
          f"orders {rows['orders']:,} rows, corrections {corr:,} rows, x{a.replicas}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
