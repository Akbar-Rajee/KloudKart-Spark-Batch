# ADR-006: Schema contracts and write-audit-publish

| | |
|---|---|
| **Status** | Accepted, 2026-12-12 (updated 2026-12-15 to 2026-12-17: mart reconciliation, robustness review, month lateness check) |
| **Decision** | **Every raw file must match a schema contract before anything is written, and every run writes to a `staging` branch, audits it, then fast-forwards `main`.** A failure at any point leaves `main` untouched. |
| **Evidence** | `evidence/drills/rehearsal-2026-12-15/`; [runbook](../runbooks/recovery.md) §6 and drill log |
| **Measured on** | Spark container 4 CPU / 6 GB (Spark 4.1.2, Iceberg 1.11.0); host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |
| **Related** | `src/kloudkart/sources.py` (schemas and contracts), `src/kloudkart/runs.py` (write-audit-publish), `src/kloudkart/quality.py`; [runbook.md](../runbooks/recovery.md); incident drills |

## Context

Two failure modes matter more than speed:

1. A changed export absorbed silently. Given an explicit schema, Spark
   returns NULL for a column missing from a file (renamed) and may cast a
   changed type. A unit change (cedis to pesewas) keeps name and type. Each
   turns into plausible, wrong numbers. The history already contains one such
   change: the platform move switched four columns' meaning and types (F-01,
   F-02, F-05).
2. A half-written result seen by a reader. A job killed between "events
   rewritten" and "corrections merged" would show uncorrected or partial data
   if writes went straight to the published tables.

## Decision

Contracts at the door. Every raw file's Parquet footer (metadata only, ~5 s
for 9,200 files) is matched by name and Arrow type against the accepted
versions of its source (`clickstream/legacy`, `clickstream/platform`,
`orders/legacy`, `orders/platform`). Missing, retyped or extra columns, a
file outside the known folder layout, or a non-Parquet file stop the run
before anything is written, and the error lists every offending file and
column. A new layout is accepted only by adding a contract version with its
mapping to the curated columns, which is a reviewed code change. CSV headers
are checked the same way. The contracts live in `src/kloudkart/sources.py`.

Semantic checks behind the door catch what a schema cannot: unit price must
equal the catalogue list price (>= 99.5 % of lines), shown event price within
50-100 % of list price (>= 99 %), every order within 2 minutes of its own
purchase events (<= 0.1 % exceptions), quarantine rate <= 0.1 %, raw rows
read = footer row counts, reconciliation `unexplained` = 0.

Write-audit-publish (`src/kloudkart/runs.py`). All tables have
`write.wap.enabled`. A run does `CREATE OR REPLACE BRANCH staging` (from
main) on every table, writes and merges only on `staging`, runs the
reconciliation and the quality gate against `staging`, builds the marts and
reconciles them with the curated tables (events, units, money, the category
roll-up and the daily mart must equal exactly; added 2026-12-15, check
`marts_reconcile_with_curated`), and only then does
`fast_forward(main -> staging)` per table. A failure at any point leaves
`main` untouched.

Hardened on 16 December 2026, after an independent review of the code:

* Audit tags (Finance before/after) are created only after the publish.
* Just before the first fast-forward, the run writes a `publishing` row with
  the snapshot it will publish for each table, so a run stopped half way
  through publishing shows as such in `python kk.py status`.
* A tripped disk guard is checked again before every later step and before
  publishing, not only when it fires.
* `verify-month` compares the staged month with what is published and
  publishes only if they are identical.
* A month run stops, and asks for a full rebuild, if its data changes
  something every month depends on: a product's category, or which customers
  count as bulk buyers.
* Applied corrections are checked against every month, so a month run cannot
  mark a correction for another month "applied" without merging it.

The next run replaces `staging`, so recovery is "run the
same command again". One writer at a time is enforced with an OS file lock.
The kernel releases it if the job is killed, so there is never a stale lock.

Lateness contract (17 December 2026): a month run reads arrival folders up to
`ARRIVAL_LATENESS_DAYS` (10) after the month. Every run measures the lateness of
every row it reads and stops before writing if any exceeds the window, so a
later re-send can never be silently cut off.

## Evidence

Both failure modes were rehearsed on the dev tables on 15 December 2026
(`evidence/drills/rehearsal-2026-12-15/`, summarised in the
[runbook](../runbooks/recovery.md)):

* Drill 2, column renamed (`discount_ghs` to `discount`): the run stopped in
  13 s, before reading any data, naming the file and both columns ("Nothing was
  written"). The re-typed column (decimal to double) stopped the same way.
  `main` was untouched.
* Drill 1, rebuild killed 30 s into the events phase: the status command showed
  `NO END RECORD`, `main` stayed on the previous snapshot of every table, and
  the re-run succeeded.
* The contract check reads only file footers: about 5 s for 9,200 files.

## Alternatives rejected

| Alternative | Why not | Cost if wrong |
|---|---|---|
| `mergeSchema` / schema inference | Forbidden by the brief; also absorbs drift by design | Silent NULL revenue |
| Explicit Spark schema only | Missing columns become NULL without error | Same |
| Accept additive columns automatically | A `currency` or `unit` column changes the meaning of existing ones | Silent unit errors |
| Write directly to main, roll back on failure | Readers can see the intermediate state; rollback is a manual step at 3 a.m. | Adwoa queries half a rebuild |
| Separate staging tables + swap | Loses table identity and history (tags, time travel); doubles storage | Audit trail broken on every rebuild |

## Consequences

* Drill 2 (changed column) ends in a loud stop naming the file and column,
  with `main` unchanged. There is nothing to roll back.
* Drill 1 (killed write) leaves `main` at the last good snapshot. The dead
  run's files are orphans, removed by `remove_orphan_files`.
* Publishing is per table, because Iceberg has no multi-table transaction in
  a file-system catalog. The window between the first and last fast-forward
  is ~1 s. If a job dies inside it, some tables are new and some old, and the
  runbook's answer is the same re-run. Stated and accepted.
* Strictness costs a code change for harmless additive columns. Accepted: the
  brief values a loud stop over a silent wrong number, and a reviewer should
  see any new column before Nana's numbers depend on it.
