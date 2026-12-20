# Hygiene review, 20 December (after the grader's sloppiness report)

The grader's report cost 2.91 points across readability, structure, correctness and reproducibility. Every finding was fixed, or kept with the reason below. The same checks were added to the professional hygiene checklist, and the whole repository was swept with them, not only the lines named.

Measured on: the Spark container, 4 CPU and 6 GB (`compose.yml`), on the dev dataset.

## Findings and fixes

| Finding | Fix |
|---|---|
| `scope.py`: the December rollover used bool arithmetic, with a `noqa: PLR2004` | `next_month_start(year, month)` with an explicit December branch, shared by `month_bounds` and the partition-evolution bench. Magic numbers are named (`DECEMBER`, `JANUARY`, `COPIES_WITH_A_MIDDLE`), so no `noqa: PLR2004` is left anywhere |
| `scope.py`: the legacy set always added the month of `last` | the set holds the run's month and the month of the window's end only; months after the legacy storefront stopped (finding F-01) match no legacy folder, on purpose (docstring) |
| `rollback.py`: the tag and snapshot id were written into SQL | the tag and the snapshot id are compared as values in DataFrame filters; `--tables` accepts only the published tables (argparse `choices`); the snapshot id is an `int` before the `CALL` |
| `rollback.py`: `SystemExit` skipped `main.py`'s exit codes | it raises `InputNotFound`, which `main.py` maps to 65 (needs a person); `runbooks/recovery.md` says so |
| `main.py`: the job list was written twice | one list of module names; the modules are imported from it |
| `compare_promo.py`: an empty cell became 0; `sys.argv` | `value()` returns `None` for an empty cell, and a value present on one side only is a difference; argparse; run with `python kk.py compare-promo CSV` (no hand-built `PYTHONPATH`) |
| `memory_guards.py`: driver memory defaulted to `1g`; sizes parsed with `float` | a missing `spark.driver.memory` is refused (it is set to 4g in `spark-defaults.conf`); sizes parsed with `Decimal` |
| `replicate_history.py`: codec read from one column of one row group | every row group and column is checked, and a mix is refused |
| `replicate_history.py`: the 3x copy had no run record | `_replica_manifest.json` and `_replica_checksums.sha256` (one SHA-256 per file) are written with every copy; `python kk.py replicate 3 history --manifest-only` recorded the existing copy (`evidence/scale/full_x3_2026-12-19/replica_manifest.json`) |
| `config.py`: `LAKE_DIR` and the data root hardcoded `/home/jovyan` | every folder derives from `KK_ROOT`, each overridable (`KK_LAKE_DIR`, `KK_DATA_ROOT`, `KK_EVIDENCE_DIR`); README "Paths" |
| `spark_ui.py`: port 4040 hardcoded | the address comes from the running application (`sparkContext.uiWebUrl`), or `KK_SPARK_UI_URL`; `stage_report.py` reads `KK_HISTORY_URL` |
| `mem_sampler.sh`: unquoted `$cg`; cgroup v2 not stated | every expansion quoted (ShellCheck reports nothing); cgroup v2 is in the README prerequisites |

## Found by the wider sweep

| Where | Now |
|---|---|
| `orders.py`: the corrections `MERGE` wrote the run id into SQL | the run id travels as a column of the `USING` view |
| `duckdb_pipeline.py`, `compact_raw.py`: DuckDB sizes written into `SET` (DuckDB binds no parameters there) | each size is checked against a size pattern by argparse first (`bench/cli.py`, tested) |
| `duckdb_pipeline.py`, `stage_report.py`: `SystemExit` inside functions | typed exceptions, turned into an exit message at the script's entry point |
| `kk.py`: two `noqa: PLR2004` | named constants |

## Kept, with the reason

| Hit | Reason |
|---|---|
| `CALL lake.system...(table => '{t}')` in maintenance, migrations and benches | the table names come from the code's own fixed lists, never from input; Iceberg procedures take the table as a string |
| `coalesce(sum(...), 0)` and `or 0` after a SQL `SUM` | `SUM` over no rows is NULL, and no rows means a total of zero; a missing value in a row is never turned into 0 |
| `/home/jovyan` in `kk.py` | `kk.py` runs on the host and names the folder inside the container image, which the image fixes |

## What a test hit
The first dev rebuild failed: Spark does not bind SQL parameters on Iceberg metadata tables such as `t.refs` (`UNBOUND_SQL_PARAMETER`). Nothing was published (write-audit-publish), and the failed run's record is kept (`evidence/runs/dev/rebuild-20261220T194633Z-513299.json`). The fix: DataFrame filters for the metadata tables, a column for the `MERGE`. The lesson is in the checklist.

## Proof
* `uvx ruff check src tests kk.py`: all checks passed. ShellCheck: nothing reported.
* Unit tests: 67 passed (6 new: the December rollover, a missing driver memory, `Decimal` sizes, empty cells in `compare-promo`, the rollback table whitelist, DuckDB size checks).
* Dev rebuild, end to end: succeeded in 161.4 s; marts reconcile with curated (2,147,381 events); the `MERGE` stamped 35 corrected rows with the run id (`dev_rebuild_hygiene_2026-12-20.log`).
* Rollback dry runs, by tag and by run: plans printed, nothing changed. Missing tag: exit 65 (`InputNotFound`). A table outside the list: refused by argparse.
* `python kk.py compare-promo`: 74 promotions, 8 columns, identical to DuckDB.
* Spark UI address from the application answered `/applications`; `mem_sampler.sh` sampled for 5 s.

## Checks added after the Streaming lab's report (same day)
The Streaming lab's report added checks to the checklist; this repository was swept with them too.

| Check | Found here | Decision |
|---|---|---|
| Time zone fixed before anything reads it | the unit tests' process zone was not set; PySpark converts a naive datetime given for a `timestamp` column with the process's zone | Fixed: `tests/conftest.py` sets `TZ=UTC` and calls `time.tzset()` before any other import; 67 passed |
| Naive datetimes | in the tests only, for `TIMESTAMP_NTZ` columns | Kept: the tables store Ghana's wall-clock time (UTC all year) as `TIMESTAMP_NTZ`, and a naive datetime is that type in Python |
| Argument parsing at import time, no-op f-strings, `${X:+..}${X:-..}`, hardcoded DB users, fixed interpreter names | none | - |
| Files opened for append | `evidence/tuning/ladder.jsonl` and the bench result files | Kept: they are append-only measurement records, one line per run, written only when a bench runs; they are evidence, not service logs |
