# ADR-002: Layout of the curated tables (partitioning, file size, compression, order)

| | |
|---|---|
| **Status** | Accepted (revised once by measurement, see "History"), 2026-12-12 (revised 2026-12-15: M006 monthly partitions) |
| **Decision** | **Curated tables are partitioned by month, written as 128 MB zstd files with a hash distribution.** `marts.hourly_activity` moved from yearly to monthly partitions in place (M006), so a one-month re-run no longer rewrites eleven unchanged months. |
| **Evidence** | `evidence/layout/layout_experiments.md`; [runtime report](../docs/runtime_report.md) §4 |
| **Measured on** | Spark container 4 CPU / 6 GB (Spark 4.1.2, Iceberg 1.11.0); host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |
| **Deciders** | data engineer (author) |
| **Related** | [data findings](../docs/data_findings.md) F-07, F-15; [ADR-004](ADR-004-uneven-work.md) (uneven work); migrations M001, M003; `evidence/layout/layout_experiments.{md,json}`; [runtime report](../docs/runtime_report.md) |

## Context

Who reads the tables, and how:

| Reader | Typical question | Shape |
|---|---|---|
| Promotion mart (every run) | one category, one 2–24 h window, and the same window on ~10 ordinary days | many narrow time slices |
| Adwoa (after the requirement change) | "the last 90 days, by day and category" | a quarter of a year, grouped |
| A single-month reprocess | replace exactly one month | write, then reconcile one month |
| The live pipeline (next phase) | append recent days, read recent days | narrow, recent |

Volume: 107.4 M curated events (~1.7 GB as zstd Parquet) and 5.1 M order lines
(~0.11 GB). Raw clickstream arrives as 9,233 files, 8,847 of them 33 KB
micro-batches (F-15).

## Decision

| Table | Partitioning | Target file | Compression | Order within files | Write distribution |
|---|---|---|---|---|---|
| `curated.events` | `months(event_ts)` | 128 MB | zstd level 3 | none | hash by partition |
| `curated.order_lines` | `months(order_ts)` | 128 MB | zstd level 3 | `order_date, category` | hash by partition |
| `curated.quarantine` | `source, period_month` | 128 MB | zstd | none | hash |
| `marts.hourly_activity` | `months(hour_start)` (was `years`, changed in place by M006) | 128 MB | zstd | none | hash |
| `marts.daily_category_activity` | `years(activity_date)` | 128 MB | zstd | none | hash |
| reference, `marts.promo_*`, `audit.*` | none | | zstd | | |

On top of that: Parquet row groups of 32 MB on events (more min/max statistics
per file), Iceberg format v2, copy-on-write for deletes, updates and merges (so
readers never merge delete files), metadata metrics truncated to 16 characters,
and maintenance (`python kk.py maintain`) bin-packs anything under target after
month reprocesses.

The daily marts answer "last 90 days by day and category" (M001): 3,655 rows
for two years, read in well under a second. The large tables stay monthly.

## Evidence

`python kk.py layout` copies the last six months of curated events (31.6 M rows)
into throw-away Iceberg tables, one layout at a time, and runs three real query
shapes 3 times each after a warm-up, on the pinned Spark container. Bytes and
files come from Iceberg's own scan metrics.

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

1. Curating at all is the big win. Every curated layout is 2–4x faster than the
   raw exports, and the flash-window query reads 78 MB instead of 537 MB. The
   raw files are organised by arrival, not by event time, so nothing in them
   can be skipped.
2. Daily partitions do not help the 90-day question. It needs ~16 M of the
   31.6 M rows whatever the layout. Daily reads 93 files instead of 6 and is
   slightly slower (1.83 s vs 1.53 s), and the full scan is 75 % slower (188
   small files). Daily only wins the two-hour window, which already takes
   0.3 s and is answered from the hourly mart anyway.
3. zstd over snappy: 28 % fewer bytes (503 vs 699 MB) at the same speed. gzip
   is no smaller and writes 13 % slower.
4. No sort for events. The local sort cost 43 % more write time (136 s vs 95 s
   on the sample; on the full rebuild it was the 460 s write stage that spilled
   3.3 GB, see ADR-004) and bought nothing measurable. The flash query scans the
   same 4.9 M rows sorted or not, because a 32 MB row group spans about ten
   days, so min/max statistics cannot skip anything within a month. Order lines
   keep their sort: 5 M rows, negligible cost.
5. Monthly fits the operations. A single-month reprocess replaces exactly the
   files of one partition, so the other months' files are provably the same
   objects afterwards (`python kk.py verify-month`, `evidence/verify/`).

At three times the volume ([ADR-001](ADR-001-distributed-processing.md)) events
reach ~190 MB per month: still a handful of files at the 128 MB target, so the
decision holds.

### History

v1 (the first build) used `WRITE ORDERED BY event_date, category, event_type`.
Two findings, both from measurement, changed it.

First, the Spark UI of the first timed rebuild showed two extra full scans of
the raw input before the write. `WRITE ORDERED BY` silently switches an Iceberg
table to range distribution, whose partitioner samples its input first, and
this overrides our `hash` property. Migration M003 fixed it: `WRITE UNORDERED`
plus `write.distribution-mode=hash` for events, and `WRITE DISTRIBUTED BY
PARTITION LOCALLY ORDERED BY` for order lines. Second, the experiments above
showed the sort was not paying for itself.

M001 was first written to evolve both tables to daily partitions for the recent
90 days. The experiments rejected it before it reached production: only the
throw-away dev environment ran it, and that was rebuilt. There was a further
reason. Iceberg writes every new file with the current spec, so every later
rebuild would have laid out all two years by day (~730 partitions of 2.5 MB),
not just the recent quarter.

#### Partition evolution on an existing table (M006)

The hourly mart was first partitioned by year: at ~45 k rows a year, the
smallest layout. The month reprocess then showed the cost. It replaces one
month of the mart with a DELETE that rewrites the whole year's file to drop one
month, which rewrites eleven months that did not change. M006 changed the spec
to `months(hour_start)` on the existing production table, with no rebuild:

* `ALTER TABLE ... REPLACE PARTITION FIELD years(hour_start) WITH
  months(hour_start)` is one metadata commit. On production the main snapshot
  (4009715117846712492), the 3 data files and the totals (87,720 rows, net GHS
  22,741,874,800.22, 160,867,940 views) were identical before and after. The
  migration checks this itself and fails if anything was rewritten.
* Iceberg keeps both specs. The old yearly files are still read and pruned by
  their own spec. Only files written from then on use the monthly one, so the
  table moves to the new layout one write at a time. The first month reprocess
  after M006 (2025-11) deleted the month from the 2025 year file, which wrote
  the other 11 months (40,200 rows) as 11 monthly files, and appended November
  as a 12th. The 2024 and 2026 year files were not touched and are still in the
  yearly spec (2 files, 43,920 rows). Every later reprocess of a 2025 month now
  rewrites one month file, not the year. The month check still found the
  result identical to the full rebuild (`evidence/verify/prod/2025-11.json`).
  Later rebuilds and maintenance have since rewritten every file, so production
  now holds only monthly files and the mixed snapshots have expired. To show the
  mixed state, `python kk.py partition-evolution` replays M006 on a copy of the
  table and reproduces exactly these numbers (2 yearly files, 43,920 rows; 12
  monthly files, 43,800 rows; totals equal to production at every step):
  `evidence/iceberg/prod/partition_evolution.md`.
* Consequence to know: until the next full rebuild the table mixes specs.
  Readers do not see it, but a query for one month in a year still in the old
  spec opens that whole year's file (0.32 MB against 0.11 MB for the 2024-11
  query in the replay). A full rebuild, or a compaction run with
  `rewrite_data_files` (it writes with the current spec), finishes the move.

The same mechanism is why daily partitions on events were rejected (below):
evolution is cheap on the day it is applied, but every later write follows the
new spec, so a spec chosen for the last 90 days would reshape all two years at
the next rebuild.

## Alternatives rejected

| Alternative | Why not |
|---|---|
| Daily partitions (all or recent) | measured above: no gain for the 90-day query, 17x files, slower scans; Iceberg would apply it to every rebuild |
| Partition by category too | 4 categories x 25 months of ~16 MB files; category filters are cheap within a month file, and every promotion is one category, already answered by the mart |
| Snappy (Spark's default) | 28 % more bytes for no speed gain |
| Sorted writes for events | +43 % write time, no pruning at this file and row-group size |
| Merge-on-read deletes | readers (Adwoa's SQL, the live pipeline) would have to merge delete files; corrections touch one file per month anyway |

## Consequences

* Two years of events come to ~30 files. File count is bounded by months, not
  by how often data arrives, and maintenance compacts what month reprocesses
  leave behind.
* Narrow time-window questions read the hourly mart (90 k rows), not events.
* If the live pipeline later needs sub-day pruning on fresh data, the place for it is a
  separate recent-data table or the hourly mart, not daily partitions on two
  years of history.
