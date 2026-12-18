"""The raw sources: their explicit schemas, and the check that every file matches.

Nothing is read with schema inference or schema merging. Each raw export has one
or more accepted layouts ("contracts"): the exact Parquet columns and types a
file must have. The storefront changed platforms in July 2025, so clickstream
and order exports each have a legacy and a platform layout.

Why each contract has both an Arrow schema and a Spark schema: when Spark is
given an explicit schema it quietly returns NULL for a column that is missing
from a file, for example one that was renamed. That is how a changed export
would turn into wrong numbers with no error. So before Spark reads anything,
the Parquet footer of every file (a few KB of metadata) is compared with the
Arrow schema, and a file that matches no contract stops the run. The footers
also give each file's row count, which is the starting point of the row
reconciliation.
"""

from __future__ import annotations

import datetime as dt
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import types as T


class SchemaContractViolation(RuntimeError):
    """A raw file does not match any accepted layout. The run must stop."""


@dataclass(frozen=True)
class Contract:
    """One accepted physical layout of a raw export."""

    source: str           # "clickstream" or "orders"
    version: str          # "legacy" or "platform"
    arrow: pa.Schema      # what the Parquet footer must say
    spark: T.StructType   # the explicit schema Spark reads the file with
    description: str

    @property
    def key(self) -> str:
        return f"{self.source}/{self.version}"


def _contract(source: str, version: str, description: str,
              cols: list[tuple[str, pa.DataType, T.DataType]]) -> Contract:
    return Contract(
        source=source, version=version, description=description,
        arrow=pa.schema([pa.field(n, a) for n, a, _ in cols]),
        spark=T.StructType([T.StructField(n, s, True) for n, _, s in cols]),
    )


# ------------------------------------------------------------- clickstream
MAX_ERRORS_SHOWN = 20   # offending files listed in a contract error; the count covers the rest

_EVENT_HEAD = [
    ("event_id", pa.string(), T.StringType()),
    ("session_id", pa.string(), T.StringType()),
    ("customer_id", pa.int64(), T.LongType()),
    ("product_id", pa.int32(), T.IntegerType()),
    ("event_type", pa.string(), T.StringType()),
]
_EVENT_TAIL = [
    ("device", pa.string(), T.StringType()),
    ("city", pa.string(), T.StringType()),
    ("referrer", pa.string(), T.StringType()),
    ("order_id", pa.string(), T.StringType()),
]

CLICKSTREAM_LEGACY = _contract(
    "clickstream", "legacy",
    "Old storefront, to 2025-07-11. Folders year=/month= by month of arrival. "
    "Naive local timestamps, prices in cedis as floats, anonymous shoppers have "
    "a NULL customer_id, event names page_view and cart_add.",
    _EVENT_HEAD + [
        ("event_ts", pa.timestamp("us"), T.TimestampNTZType()),
        ("price_ghs", pa.float64(), T.DoubleType()),
    ] + _EVENT_TAIL,
)

CLICKSTREAM_PLATFORM = _contract(
    "clickstream", "platform",
    "New platform, from 2025-07-14. Folders ingest_date= by day of arrival. "
    "UTC timestamps, prices in whole pesewas, anonymous shoppers have "
    "customer_id 0, event names view and add_to_cart, extra app_version column.",
    _EVENT_HEAD + [
        ("event_ts", pa.timestamp("us", tz="UTC"), T.TimestampType()),
        ("price_pesewas", pa.int64(), T.LongType()),
    ] + _EVENT_TAIL + [
        ("app_version", pa.string(), T.StringType()),
    ],
)


# ------------------------------------------------------------------ orders
def _order_cols(customer: tuple[pa.DataType, T.DataType]):
    return [
        ("order_id", pa.string(), T.StringType()),
        ("line_no", pa.int32(), T.IntegerType()),
        ("customer_id", customer[0], customer[1]),
        ("product_id", pa.int32(), T.IntegerType()),
        ("quantity", pa.int32(), T.IntegerType()),
        ("unit_price_ghs", pa.decimal128(12, 2), T.DecimalType(12, 2)),
        ("discount_ghs", pa.decimal128(12, 2), T.DecimalType(12, 2)),
        ("promo_code", pa.string(), T.StringType()),
        ("order_ts", pa.timestamp("us"), T.TimestampNTZType()),
        ("channel", pa.string(), T.StringType()),
        ("city", pa.string(), T.StringType()),
        ("status", pa.string(), T.StringType()),
        ("exported_at", pa.timestamp("us"), T.TimestampNTZType()),
    ]


ORDERS_LEGACY = _contract(
    "orders", "legacy",
    "Order exports up to 2025-07-02: numeric customer_id.",
    _order_cols((pa.int64(), T.LongType())),
)

ORDERS_PLATFORM = _contract(
    "orders", "platform",
    "Order exports from 2025-08-02: customer_id as text, 'C' + 7 digits.",
    _order_cols((pa.string(), T.StringType())),
)

CONTRACTS: dict[str, list[Contract]] = {
    "clickstream": [CLICKSTREAM_LEGACY, CLICKSTREAM_PLATFORM],
    "orders": [ORDERS_LEGACY, ORDERS_PLATFORM],
}
CONTRACT_BY_KEY = {c.key: c for cs in CONTRACTS.values() for c in cs}


# --------------------------------------------------------- reference files
PRODUCTS = T.StructType([
    T.StructField("product_id", T.IntegerType(), False),
    T.StructField("product_name", T.StringType(), True),
    T.StructField("category", T.StringType(), True),
    T.StructField("subcategory", T.StringType(), True),
    T.StructField("brand", T.StringType(), True),
    T.StructField("list_price_ghs", T.DecimalType(12, 2), True),
    T.StructField("launched_on", T.DateType(), True),
])
PRODUCTS_ARROW = pa.schema([
    pa.field("product_id", pa.int32()),
    pa.field("product_name", pa.string()),
    pa.field("category", pa.string()),
    pa.field("subcategory", pa.string()),
    pa.field("brand", pa.string()),
    pa.field("list_price_ghs", pa.decimal128(12, 2)),
    pa.field("launched_on", pa.date32()),
])

# CSV files are read as text and cast afterwards, so a bad value becomes a
# counted rejection with a reason instead of a silent NULL.
PROMOTIONS_CSV = T.StructType([
    T.StructField(n, T.StringType(), True) for n in (
        "promo_code", "promo_name", "category", "hero_product_id",
        "discount_pct", "starts_at_local", "ends_at_local")
])
CORRECTIONS_CSV = T.StructType([
    T.StructField(n, T.StringType(), True) for n in (
        "order_id", "line_no", "correct_discount_ghs", "reason", "raised_on")
])


# ------------------------------------------------------- checking the files
# The arrival folder in each file's path.
_ARRIVAL_FOLDER = {
    "clickstream": re.compile(r"/(?:ingest_date=(?P<day>\d{4}-\d{2}-\d{2})"
                              r"|year=(?P<y>\d{4})/month=(?P<m>\d{2}))/"),
    "orders": re.compile(r"/export_date=(?P<day>\d{4}-\d{2}-\d{2})/"),
}


@dataclass(frozen=True)
class SourceFile:
    path: str
    source: str
    contract: str          # for example "clickstream/platform"
    num_rows: int
    size_bytes: int
    mtime: float
    partition: str         # arrival folder: "2025-11-03" (a day) or "2025-03" (a month)
    # Order exports only, from the footer statistics: the range of order_ts in
    # the file and how many rows have none. None when a row group has no
    # statistics, so the file is never skipped on their account.
    ts_min: dt.datetime | None = None
    ts_max: dt.datetime | None = None
    ts_nulls: int | None = None


def schema_diff(found: pa.Schema, want: pa.Schema) -> list[str]:
    """Readable list of the differences between two schemas."""
    f = {x.name: x.type for x in found}
    w = {x.name: x.type for x in want}
    out = []
    for name, typ in w.items():
        if name not in f:
            out.append(f"missing column '{name}' (expected {typ})")
        elif not f[name].equals(typ):
            out.append(f"column '{name}' is {f[name]}, expected {typ}")
    out += [f"unexpected column '{name}' ({typ})" for name, typ in f.items() if name not in w]
    return out


def match_contract(source: str, schema: pa.Schema) -> tuple[Contract | None, list[str]]:
    """The contract the schema matches, or None and the differences from the closest one.

    Columns are matched by name and type. Order and nullability do not matter.
    An extra column is also a mismatch: a new column such as a currency or unit
    can change what an old column means, and a loud stop is better than wrong
    numbers. Accepting a new layout means adding a contract above.
    """
    best: tuple[int, list[str]] | None = None
    for c in CONTRACTS[source]:
        diff = schema_diff(schema, c.arrow)
        if not diff:
            return c, []
        if best is None or len(diff) < best[0]:
            best = (len(diff), [f"closest contract {c.key}:"] + diff)
    return None, best[1] if best else ["no contracts defined"]


def _arrival_partition(source: str, path: str) -> str:
    m = _ARRIVAL_FOLDER[source].search(path)
    if not m:
        raise SchemaContractViolation(
            f"{path}: file is not inside a known arrival folder. Raw exports must "
            "keep the generator's folder layout.")
    return m.group("day") or f"{m.group('y')}-{m.group('m')}"


def _column_range(meta: pq.FileMetaData, column: str):
    """(min, max, nulls) of a column over all row groups, or None if any lacks statistics."""
    idx = meta.schema.to_arrow_schema().get_field_index(column)
    if idx < 0:
        return None
    lo = hi = None
    nulls = 0
    for g in range(meta.num_row_groups):
        st = meta.row_group(g).column(idx).statistics
        if st is None or st.null_count is None:
            return None
        nulls += st.null_count
        if not st.has_min_max:          # a row group of NULLs only
            continue
        lo = st.min if lo is None else min(lo, st.min)
        hi = st.max if hi is None else max(hi, st.max)
    return lo, hi, nulls


def _inspect(source: str, path: Path) -> tuple[SourceFile | None, str | None]:
    try:
        meta = pq.read_metadata(path)
        schema = meta.schema.to_arrow_schema()
    except Exception as exc:  # unreadable or truncated file
        return None, f"{path}: cannot read the Parquet footer ({exc})"
    contract, diff = match_contract(source, schema)
    if contract is None:
        return None, f"{path}:\n      " + "\n      ".join(diff)
    st = path.stat()
    ts = _column_range(meta, "order_ts") if source == "orders" else None
    return SourceFile(
        path=str(path), source=source, contract=contract.key,
        num_rows=meta.num_rows, size_bytes=st.st_size, mtime=st.st_mtime,
        partition=_arrival_partition(source, str(path)),
        ts_min=ts[0] if ts else None, ts_max=ts[1] if ts else None,
        ts_nulls=ts[2] if ts else None,
    ), None


def discover(root: Path, source: str, threads: int = 16) -> list[SourceFile]:
    """List and check every Parquet file of one source.

    Raises SchemaContractViolation listing all bad files, not just the first,
    so whoever is on call sees the whole extent of the change.
    """
    files = sorted(p for p in root.rglob("*") if p.is_file())
    parquet = [p for p in files if p.suffix == ".parquet"]
    if not parquet:
        raise SchemaContractViolation(f"no Parquet files found under {root}")
    with ThreadPoolExecutor(max_workers=threads) as pool:
        results = list(pool.map(lambda p: _inspect(source, p), parquet))
    errors = [e for _, e in results if e]
    errors += [f"{p}: unexpected non-Parquet file in a raw export folder"
               for p in files if p.suffix != ".parquet"]
    if errors:
        shown = "\n  - ".join(errors[:MAX_ERRORS_SHOWN])
        more = (f"\n  ... and {len(errors) - MAX_ERRORS_SHOWN} more"
                if len(errors) > MAX_ERRORS_SHOWN else "")
        raise SchemaContractViolation(
            f"{len(errors)} {source} file(s) under {root} do not match an accepted "
            f"layout. Nothing was written.\n  - {shown}{more}\n"
            "If the change is intended, add a contract in src/kloudkart/sources.py "
            "and map it to the curated columns, then run again. "
            "See runbooks/recovery.md, section 6.")
    return [r for r, _ in results if r]


def check_csv_header(path: Path, expected: list[str]) -> None:
    """A reference CSV must have exactly the header the readers expect."""
    with open(path, encoding="utf-8") as f:
        header = f.readline().rstrip("\r\n").split(",")
    if header != expected:
        raise SchemaContractViolation(
            f"{path}: header {header} does not match the expected {expected}. "
            "Nothing was written.")


def check_parquet_schema(path: Path, expected: pa.Schema) -> None:
    diff = schema_diff(pq.read_schema(path), expected)
    if diff:
        raise SchemaContractViolation(f"{path}: " + "; ".join(diff))


def files_for(files: list[SourceFile], contract: str) -> list[SourceFile]:
    return [f for f in files if f.contract == contract]
