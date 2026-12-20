# ADR-005: Check every raw file against a schema contract before writing, and publish every run through write-audit-publish

- **Status:** Accepted (amended 2026-12-17)
- **Date:** 2026-12-12
- **Decision owner:** Akbar Rajee (data engineer)

## Context

Nana's figures must never be silently wrong, and readers must never see a
half-finished run. Two failure modes therefore matter more than speed:

1. A changed export absorbed silently. Given an explicit schema, Spark
   returns NULL for a column missing from a file (renamed) and may cast a
   changed type. A unit change (cedis to pesewas) keeps name and type. Each
   turns into plausible, wrong numbers. The history already contains one such
   change: the platform move switched four columns' meaning and types (F-01,
   F-02, F-05).
2. A half-written result seen by a reader. A job killed between "events
   rewritten" and "corrections merged" would show uncorrected or partial data
   if writes went straight to the published tables.

### Machine, evidence and related records

- **Measured on:** Spark container 4 CPU / 6 GB (Spark 4.1.2, Iceberg 1.11.0); host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2).
- **Evidence:** `evidence/drills/rehearsal-2026-12-15/`; `evidence/drills/final-check-2026-12-19/`; [runbook](../runbooks/recovery.md) §6 and drill log.
- **Related:** `src/kloudkart/sources.py` (schemas and contracts), `src/kloudkart/runs.py` (write-audit-publish), `src/kloudkart/quality.py`; [runbook.md](../runbooks/recovery.md); incident drills.

## Decision

**Every raw file must match a schema contract before anything is written, and
every run writes to a `staging` branch, audits it, then fast-forwards `main`.**
A failure at any point leaves `main` untouched.

### Contracts at the door

Every raw file's Parquet footer (metadata only, ~5 s for 9,200 files) is matched by name and Arrow type against the accepted
versions of its source (`clickstream/legacy`, `clickstream/platform`,
`orders/legacy`, `orders/platform`). Missing, retyped or extra columns, a
file outside the known folder layout, or a non-Parquet file stop the run
before anything is written, and the error lists every offending file and
column. A new layout is accepted only by adding a contract version with its
mapping to the curated columns, which is a reviewed code change. CSV headers
are checked the same way. The contracts live in `src/kloudkart/sources.py`.

### Semantic checks behind the door

A file can match its contract and still carry wrong values (a unit change
keeps name and type). A quality gate of semantic checks catches those: prices
against the catalogue, orders against their purchase events, the quarantine
rate, and the row reconciliation. Each has a threshold, and any failure stops
the run before publishing. The checks and their thresholds are listed in
[data findings](../docs/data_findings.md), "Quality gate thresholds"
(code: `src/kloudkart/quality.py`).

### Write-audit-publish

Implemented in `src/kloudkart/runs.py`. All tables have `write.wap.enabled`. A run does `CREATE OR REPLACE BRANCH staging` (from
main) on every table, writes and merges only on `staging`, runs the
reconciliation and the quality gate against `staging`, builds the marts and
reconciles them with the curated tables (events, units, money, the category
roll-up and the daily mart must equal exactly; check
`marts_reconcile_with_curated`), and only then does
`fast_forward(main -> staging)` per table. A failure at any point leaves
`main` untouched.

### Publish safeguards

Added on 16 December 2026, after an independent review of the code:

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

### Recovery and concurrency

The next run replaces `staging`, so recovery is "run the
same command again". One writer at a time is enforced with an OS file lock.
The kernel releases it if the job is killed, so there is never a stale lock.

### Lateness window

Added on 17 December 2026. A month run reads arrival folders up to
`ARRIVAL_LATENESS_DAYS` (10) after the month. Every run measures the lateness of
every row it reads and stops before writing if any exceeds the window, so a
later re-send can never be silently cut off.

### Evidence: rehearsed failures

Both failure modes were rehearsed on the dev tables on 15 December 2026
(`evidence/drills/rehearsal-2026-12-15/`, summarised in the
[runbook](../runbooks/recovery.md)), on the Spark container (4 CPU / 6 GB):

* Drill 2, column renamed (`discount_ghs` to `discount`): the run stopped in
  13 s, before reading any data, naming the file and both columns ("Nothing was
  written"). The re-typed column (decimal to double) stopped the same way.
  `main` was untouched.
* Drill 1, rebuild killed 30 s into the events phase: the status command showed
  `NO END RECORD`, `main` stayed on the previous snapshot of every table, and
  the re-run succeeded.
* The contract check reads only file footers: about 5 s for 9,200 files.

### History

- **2026-12-15:** the marts are reconciled with the curated tables before publishing (`marts_reconcile_with_curated`).
- **2026-12-16:** publish safeguards added after an independent code review (above).
- **2026-12-17:** the lateness window is checked on every row a run reads.
## Alternatives considered

### Alternative A: `mergeSchema` or schema inference

- **How it would work:** let the reader work out each file's schema and merge the differences.
- **Why it is attractive:** new or changed columns load without a code change.
- **Why rejected:** forbidden by the brief; it also absorbs drift by design. Cost if wrong: silent NULL revenue.

### Alternative B: an explicit Spark schema only

- **How it would work:** read every file with a fixed schema and no footer check.
- **Why it is attractive:** it meets the brief's explicit-schema rule with no extra step.
- **Why rejected:** missing columns become NULL without error. Cost if wrong: silent NULL revenue, as above.

### Alternative C: accept additive columns automatically

- **How it would work:** let a new column through as long as no existing column changes.
- **Why it is attractive:** harmless additions need no code change.
- **Why rejected:** a `currency` or `unit` column changes the meaning of existing ones. Cost if wrong: silent unit errors.

### Alternative D: write directly to main, roll back on failure

- **How it would work:** write to the published tables and undo by rollback if the run fails.
- **Why it is attractive:** no branch to manage.
- **Why rejected:** readers can see the intermediate state; rollback is a manual step at 3 a.m. Cost if wrong: Adwoa queries half a rebuild.

### Alternative E: separate staging tables, then a swap

- **How it would work:** build copies of every table, then swap them in.
- **Why it is attractive:** a familiar pattern.
- **Why rejected:** it loses table identity and history (tags, time travel) and doubles storage. Cost if wrong: audit trail broken on every rebuild.

## Consequences

- **What this buys:** drill 2 (changed column) ends in a loud stop naming the file and column, with `main` unchanged. There is nothing to roll back. Drill 1 (killed write) leaves `main` at the last good snapshot. Recovery is "run the same command again".
- **What this costs:** strictness costs a code change for harmless additive columns. Accepted: the brief values a loud stop over a silent wrong number, and a reviewer should see any new column before Nana's numbers depend on it. The dead run's files are orphans, removed by `remove_orphan_files`.
- **What it costs the client if I am wrong:** publishing is per table, because Iceberg has no multi-table transaction in a file-system catalog. The window between the first and last fast-forward is ~1 s. If a job dies inside it, some tables are new and some old, and the runbook's answer is the same re-run. Stated and accepted.
- **What would make me revisit this:** a catalog with multi-table transactions, which would close the ~1 s publishing window; or a stream of harmless additive columns that makes the code-change cost felt.

## What this survives

- **Drill 1, an interrupted write:** a rebuild killed 30 s into the events phase, rehearsed on 15 December (`evidence/drills/rehearsal-2026-12-15/`) and repeated on the final code on 19 December: every published table stayed on its previous snapshot and the re-run recovered with 0 unexplained rows (`evidence/drills/final-check-2026-12-19/`, `postmortems/2026-12-19-drill1-killed-rebuild.md`).
- **Drill 2, a changed source column:** `discount_ghs` renamed to `discount` (and a re-typed column on 15 December) stopped the run before reading any data, naming the file and columns; on 19 December it exited with code 65 ("a person must look") and nothing was published (`postmortems/2026-12-19-drill2-renamed-column.md`).
- **Out-of-memory kills of real rebuilds:** the runs killed on 15 December left `main` untouched and the next run recovered (`postmortems/2026-12-15-rebuild-oom-kills.md`, `evidence/incidents/`).
- **Late re-sends:** the lateness check (`test_scan_measures_lateness_of_every_row_read`).
