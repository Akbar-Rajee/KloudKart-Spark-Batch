# ADR-002: Partition the curated tables by month, as 128 MB zstd files with a hash distribution and no sort on events

- **Status:** Accepted (amended 2026-12-15)
- **Date:** 2026-12-12
- **Decision owner:** Akbar Rajee (data engineer)

## Context

The brief asks for a decision on the curated-table layout: partitioning,
file size and compression. The layout decides how much each query can prune.
A poor one makes the queries of Adwoa (the analyst) slow, leaves many small files, or makes a
one-month reprocess rewrite months that did not change.

Who reads the tables, and how:

| Reader | Typical question | Shape |
|---|---|---|
| Promotion mart (every run) | one category, one 2–24 h window, and the same window on ~10 ordinary days | many narrow time slices |
| Adwoa (after the requirement change) | "the last 90 days, by day and category" | a quarter of a year, grouped |
| A single-month reprocess | replace exactly one month | write, then reconcile one month |
| The live pipeline (next phase) | append recent days, read recent days | narrow, recent |

Volume: 107.4 M curated events (~1.7 GB as zstd Parquet) and 5.1 M order
lines (~0.11 GB). Raw clickstream arrives as 9,233 files, 8,847 of them 33 KB
micro-batches (F-15).

### Machine, evidence and related records

- **Measured on:** Spark container 4 CPU / 6 GB (Spark 4.1.2, Iceberg 1.11.0); host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2).
- **Evidence:** `evidence/layout/layout_experiments.{md,json}`; [runtime report](../docs/runtime_report.md) §4.
- **Related:** [data findings](../docs/data_findings.md) F-07, F-15; [ADR-004](ADR-004-uneven-work.md) (uneven work); migrations M001, M003.

## Decision

**Curated tables are partitioned by month, written as 128 MB zstd files with
a hash distribution; events are not sorted within files, because the sort cost
43 % more write time and pruned nothing.** `marts.hourly_activity` moved from yearly to monthly
partitions in place (M006), so a one-month re-run no longer rewrites eleven unchanged months.

### The layout of each table

| Table | Partitioning | Target file | Compression | Order within files | Write distribution |
|---|---|---|---|---|---|
| `curated.events` | `months(event_ts)` | 128 MB | zstd level 3 | none | hash by partition |
| `curated.order_lines` | `months(order_ts)` | 128 MB | zstd level 3 | `order_date, category` | hash by partition |
| `curated.quarantine` | `source, period_month` | 128 MB | zstd | none | hash |
| `marts.hourly_activity` | `months(hour_start)` (was `years`, changed in place by M006) | 128 MB | zstd | none | hash |
| `marts.daily_category_activity` | `years(activity_date)` | 128 MB | zstd | none | hash |
| reference, `marts.promo_*`, `audit.*` | none | | zstd | | |

On top of that:

- Parquet row groups of 32 MB on events (more min/max statistics per file).
- Iceberg format v2.
- Copy-on-write for deletes, updates and merges, so readers never merge delete files.
- Metadata metrics truncated to 16 characters.
- Maintenance (`python kk.py maintain`) bin-packs anything under target after month reprocesses.

The daily marts answer "last 90 days by day and category" (M001): 3,655 rows
for two years, read in well under a second. The large tables stay monthly.

### Evidence: layout experiments

`python kk.py layout` copies the last six months of curated events (31.6 M
rows) into throw-away Iceberg tables, one layout at a time. It runs three
real query shapes 3 times each after a warm-up, on the pinned Spark container
(4 CPU / 6 GB). Bytes and files come from Iceberg's own scan metrics.

| Layout | Files | MB | Write s | 90 days by day x category | One 2-h flash window | Full scan |
|---|---:|---:|---:|---|---|---|
| raw exports, as delivered | 186 | 537 | n/a | 3.42 s, 537 MB, 186 files | 0.74 s, 537 MB | 3.08 s |
| monthly, zstd, unsorted (chosen) | 7 | 503 | 95 | 1.65 s, 260 MB, 4 files | 0.30 s, 78 MB, 1 file | 0.89 s |
| monthly, zstd, sorted (v1) | 11 | 499 | 136 | 1.53 s, 259 MB, 6 files | 0.29 s, 78 MB | 0.79 s |
| daily, zstd, sorted | 188 | 472 | 139 | 1.83 s, 240 MB, 93 files | 0.15 s, 3 MB | 1.38 s |
| daily, zstd, unsorted, 8 MB target | 184 | 472 | 108 | 1.69 s, 239 MB, 91 files | 0.13 s, 3 MB | 1.28 s |
| unpartitioned, zstd, sorted | 5 | 503 | 138 | 1.49 s, 283 MB | 0.42 s, 110 MB | 0.83 s |
| monthly, snappy, sorted | 12 | 699 | 135 | 1.41 s, 362 MB | 0.30 s, 109 MB | 1.02 s |
| monthly, gzip, sorted | 11 | 493 | 154 | 1.36 s, 255 MB | 0.34 s, 77 MB | 0.77 s |

What the numbers say:

1. **Curating at all is the big win.** Every curated layout is
   2–4x faster than the raw exports. The flash-window query reads 78 MB
   instead of 537 MB. The raw files are organised by arrival, not by event
   time, so nothing in them can be skipped.
2. **Daily partitions do not help the 90-day question.** It needs ~16 M of the
   31.6 M rows whatever the layout. Against the chosen layout, daily reads 93
   files instead of 4 and is slower (1.83 s vs 1.65 s). The table has 188 files
   instead of 7 (27x), and the full scan is 55 % slower (1.38 s vs 0.89 s).
   Daily only wins the two-hour window, which already takes 0.3 s and is
   answered from the hourly mart anyway.
3. **zstd over snappy:** 28 % fewer
   bytes (503 vs 699 MB) at the same speed. gzip is no smaller and writes 13 %
   slower.
4. **No sort for events.** The local sort cost 43 % more write time (136 s vs
   95 s on the sample; on the full rebuild it was the 460 s write stage that
   spilled 3.3 GB, see ADR-004) and bought nothing measurable. The flash query
   scans the same 4.9 M rows sorted or not. A 32 MB row group spans about ten
   days, so min/max statistics cannot skip anything within a month. Order
   lines keep their sort: 5 M rows, negligible cost.
5. **Monthly fits the operations.** A single-month reprocess replaces exactly
   the files of one partition. The other months' files are provably the same
   objects afterwards (`python kk.py verify-month`, `evidence/verify/`).

At three times the volume ([ADR-001](ADR-001-distributed-processing.md)) events
reach ~190 MB per month: still a handful of files at the 128 MB target, so the
decision holds.

### History

v1 (the first build) used `WRITE ORDERED BY event_date, category,
event_type`. Two findings, both from measurement, changed it.

First, the Spark UI of the first timed rebuild showed two extra full scans of
the raw input before the write. `WRITE ORDERED BY` silently switches an
Iceberg table to range distribution, whose partitioner samples its input
first, and this overrides our `hash` property.
Migration M003 fixed it: `WRITE UNORDERED` plus `write.distribution-mode=hash`
for events, and `WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY` for order
lines. Second, the experiments above showed the sort was not paying for
itself.

M001 was first written to evolve both tables to daily partitions for the
recent 90 days. The experiments rejected it before it reached production: only
the throw-away dev environment ran it, and that was rebuilt. There was a
further reason: Iceberg writes every new file with the current partition
spec, so every later rebuild would have laid out all two years by day (~730 partitions of 2.5 MB), not just the recent
quarter.

**M006, the hourly mart from yearly to monthly partitions (15 December).**
A month re-run rewrote the whole year's file of `marts.hourly_activity` to
replace one month, so M006 changed the table's partition spec from yearly to
monthly in place, in one metadata commit with no data rewritten (the migration
checks this itself). What it did on production, and a replay with both specs
side by side, are in `evidence/iceberg/prod/iceberg_operations.md` (§4) and
`evidence/iceberg/prod/partition_evolution.md`, explained in the
[runtime report](../docs/runtime_report.md) §4.

The same mechanism is why daily partitions on events were rejected. Changing
the spec is cheap on the day it is applied, but every later write follows the
new spec, so a spec chosen for the last 90 days would reshape all two years at
the next rebuild.

## Alternatives considered

### Alternative A: daily partitions (all or recent)

- **How it would work:** partition events and order lines by day, either for all two years or (M001 as first written) for the recent 90 days.
- **Why it is attractive:** it wins the two-hour flash window: 0.13-0.15 s and 3 MB read, against 0.30 s and 78 MB monthly.
- **Why rejected:** measured above against the chosen layout: no gain for the 90-day query (1.83 s vs 1.65 s), 27x the files (188 vs 7), and a 55 % slower full scan. Iceberg would also apply it to every rebuild (see "History").

### Alternative B: partition by category too

- **How it would work:** add category as a second partition field beside the month.
- **Why it is attractive:** every promotion is one category, so a category filter could skip files.
- **Why rejected:** too many small files for no gain: 4 categories x 25 months gives ~16 MB files. A category filter is already cheap within a month file, and every promotion is one category, already answered by the mart.

### Alternative C: snappy compression (Spark's default)

- **How it would work:** keep Spark's default codec.
- **Why it is attractive:** it is the default, so nothing to configure.
- **Why rejected:** 28 % more bytes for no speed gain.

### Alternative D: sorted writes for events

- **How it would work:** `WRITE ORDERED BY event_date, category, event_type` (v1).
- **Why it is attractive:** sorted files can let min/max statistics skip row groups. The 90-day query was slightly faster (1.53 s vs 1.65 s).
- **Why rejected:** +43 % write time, no pruning at this file and row-group size. It also silently switched the table to range distribution (see "History").

### Alternative E: merge-on-read deletes

- **How it would work:** deletes, updates and merges write delete files instead of rewriting data files.
- **Why it is attractive:** a write touches less data.
- **Why rejected:** it moves the cost from the writer to every reader: readers (Adwoa's SQL, the live pipeline) would have to merge delete files, and corrections touch one file per month anyway.

## Consequences

- **What this buys:** a bounded file count and month-scoped reprocesses. Two years of events come to ~30 files. File count is bounded by months, not by how often data arrives. Narrow time-window questions read the hourly mart (90 k rows), not events. A one-month reprocess replaces exactly one partition's files.
- **What this costs:** compaction after reprocesses, and a mixed-spec period after a partition change. Month reprocesses leave small files behind, which maintenance must compact. After a partition change the table mixes specs until the next full rebuild or compaction, so a one-month query in an old-spec year opens that whole year's file (0.32 MB against 0.11 MB in the replay).
- **What it costs the client if I am wrong:** sub-day queries run slower than they could, still under a second. If Adwoa's questions turn out to be mostly sub-day, the two-hour window is 0.30 s monthly against 0.13-0.15 s daily on the six-month sample. The 90-day question is not hurt.
- **What would make me revisit this:** a real need for sub-day pruning on fresh data, or a much larger month. If the live pipeline later needs sub-day pruning on fresh data, the place for it is a separate recent-data table or the hourly mart, not daily partitions on two years of history. At three times the volume events reach ~190 MB per month, still a handful of 128 MB files; a much larger month would call for re-measuring.

## What this survives

- **A partition change on a live production table (M006):** one metadata commit, with the main snapshot, the 3 data files and the totals identical before and after (`evidence/iceberg/prod/iceberg_operations.md` §4); replayed on a copy with both specs side by side (`evidence/iceberg/prod/partition_evolution.md`).
- **One-month reprocesses:** the other months' files are the very same objects afterwards, and the month equals the full rebuild row for row (`python kk.py verify-month`, `evidence/verify/prod/2025-11.json`).
- **Maintenance after many reprocesses:** compaction, expiry and orphan clean-up measured before and after per table ([runtime report](../docs/runtime_report.md) §8, `evidence/maintenance/prod/`).
- **Three times the volume:** ~190 MB of events per month at 3x still fits the 128 MB file target in a handful of files ([ADR-001](ADR-001-distributed-processing.md)).
