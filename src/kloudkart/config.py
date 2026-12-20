"""Settings and the fixed facts about the history.

Settings that change between runs come from environment variables, so the same
code builds the small dev copy and the full history. Every path derives from one
root, so the package is not tied to the container layout:

    KK_ROOT          the root the others hang off (default /home/jovyan, the
                     container's home: compose.yml mounts work/, data/ and lake/)
    KK_DATA_ROOT     folder the generator wrote (default $KK_ROOT/data/history)
    KK_LAKE_DIR      the Iceberg warehouse volume (default $KK_ROOT/lake). Keep it
                     equal to the warehouse in spark-defaults.conf.
    KK_EVIDENCE_DIR  where run logs and timings are written
                     (default $KK_ROOT/work/evidence)
    KK_ENV           "prod" (default) or another name such as "dev" or "bench".
                     Other environments write to namespaces called "<env>_curated"
                     and so on, so a test build never touches what Adwoa queries.

No secrets are read here. The only secret in the project is the Jupyter token,
and the jobs never need it.
"""

from __future__ import annotations

import datetime as dt
import os
from dataclasses import dataclass
from pathlib import Path

CATALOG = "lake"
ROOT = Path(os.environ.get("KK_ROOT", "/home/jovyan"))
LAKE_DIR = Path(os.environ.get("KK_LAKE_DIR", str(ROOT / "lake")))

# Every write goes to this Iceberg branch first and is published to main at the
# end of a run (see runs.py).
STAGING_BRANCH = "staging"

# The history covers these days, inclusive.
HISTORY_START = dt.date(2024, 10, 1)
HISTORY_END = dt.date(2026, 9, 30)

# Shopper sessions that started late on 30 Sep 2024 have events dated that
# evening. They are real. Anything earlier is not (data findings D-6).
EARLIEST_PLAUSIBLE = HISTORY_START - dt.timedelta(days=1)

# Events are filed by the day (new platform) or month (old storefront) they
# arrived, not the day they happened. Ordinary lateness is up to 3 days and the
# February 2026 re-send was up to 7 (F-07). A one-month reprocess reads arrival
# folders up to this many days after the month ends. Every run measures the real
# lateness and fails if it is ever larger (check arrival_lateness_within_window).
ARRIVAL_LATENESS_DAYS = 10

# Arrival folders are named by date: one per day on the platform (yyyy-MM-dd)
# and one per month on the legacy system (yyyy-MM). Their length tells them apart.
DAILY_FOLDER_LEN = len("2026-01-31")
MONTHLY_FOLDER_LEN = len("2026-01")

# The storefront moved platforms on this date (F-01).
PLATFORM_LIVE = dt.date(2025, 7, 14)

# The cut-over weekend: the storefront was down. These days have no orders on
# purpose, so they are never used as "ordinary days" in a baseline (F-13).
DARK_DAYS = (dt.date(2025, 7, 12), dt.date(2025, 7, 13))

# Payment gateway clock fault (F-03): app orders placed from 2025-03-01 to
# 2026-04-30 (local days, inclusive) were stamped one hour late.
GATEWAY_SKEW_FROM = dt.date(2025, 3, 1)
GATEWAY_SKEW_UNTIL = dt.date(2026, 4, 30)
GATEWAY_SKEW_SECONDS = 3600
GATEWAY_SKEW_CHANNEL = "app"

# Which namespace each table lives in.
_TABLE_NAMESPACE = {
    "events": "curated",
    "order_lines": "curated",
    "products": "curated",
    "promotions": "curated",
    "finance_corrections": "curated",
    "quarantine": "curated",
    "hourly_activity": "marts",
    "daily_category_activity": "marts",
    "promo_performance": "marts",
    "promo_baseline_days": "marts",
    "source_files": "audit",
    "reconciliation": "audit",
    "runs": "audit",
    "dq_results": "audit",
    "schema_migrations": "audit",
}


@dataclass(frozen=True)
class Settings:
    data_root: Path
    env: str
    evidence_dir: Path

    def namespace(self, name: str) -> str:
        """lake.curated in prod, lake.dev_curated in the dev environment."""
        prefix = "" if self.env == "prod" else f"{self.env}_"
        return f"{CATALOG}.{prefix}{name}"

    def table(self, name: str) -> str:
        """Full name of a pipeline table, for example table('events')."""
        return f"{self.namespace(_TABLE_NAMESPACE[name])}.{name}"

    @property
    def clickstream_dir(self) -> Path:
        return self.data_root / "clickstream"

    @property
    def orders_dir(self) -> Path:
        return self.data_root / "orders"

    @property
    def products_file(self) -> Path:
        return self.data_root / "reference" / "products.parquet"

    @property
    def promotions_file(self) -> Path:
        return self.data_root / "reference" / "promotions.csv"

    @property
    def corrections_file(self) -> Path:
        return self.data_root / "corrections" / "finance_corrections.csv"

    @property
    def lock_file(self) -> Path:
        # One writer at a time: the file-system catalog is not safe for
        # concurrent commits. Kept beside the warehouse, never in the raw data.
        return LAKE_DIR / f"kk-pipeline-{self.env}.lock"


def load_settings() -> Settings:
    return Settings(
        data_root=Path(os.environ.get("KK_DATA_ROOT", str(ROOT / "data" / "history"))),
        env=os.environ.get("KK_ENV", "prod"),
        evidence_dir=Path(os.environ.get("KK_EVIDENCE_DIR", str(ROOT / "work" / "evidence"))),
    )
