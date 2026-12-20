# ADR-003: Keep the first copy of each event and the latest export of each order line, quarantine the rest, and merge Finance's corrections before publishing

- **Status:** Accepted (amended 2026-12-19)
- **Date:** 2026-12-12
- **Decision owner:** Akbar Rajee (data engineer)

## Context

Counted twice, repeated facts inflate promotion figures, and a stale export
leaves delivered or cancelled orders as "pending". Nana must be able to show
an auditor the figures before and after Finance's corrections, and Finance
later asked that every corrected line say why.

The exports contain three kinds of "the same fact appears more than once",
and one list of facts that must override what the exports say:

| What | Size (full history) | Evidence |
|---|---|---|
| Re-sent events: the platform re-sent 9-13 Feb 2026 (mostly 10-12 Feb) into `ingest_date=2026-02-16/part-00001-resend.parquet` | 528,371 event ids twice, byte-identical payloads; FS2602B's window is inside them (+4,857 purchase events if not removed) | profile `duplicate_event_ids`: n=2, variants=1; impact `promos_with_resent_purchase_events` |
| Re-exported order month: November 2025 exported on 2025-12-02 and again on 2026-01-05 | 220,408 order lines twice; 31,199 of them changed status (pending -> delivered/cancelled/returned); no quantity, price, discount or time differs | profile `order_line_copies`, `reexport_status_transitions` |
| Finance's correction list (raised 2026-09-18) | 1,859 rows: 1,852 apply, 2 exact duplicate rows, 5 refer to order lines that exist in no export ("customer complaint refund") | profile `corrections_summary`, `corrections_exact_duplicate_rows` |

### Machine, evidence and related records

- **Measured on:** Spark container 4 CPU / 6 GB (Spark 4.1.2, Iceberg 1.11.0); host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2).
- **Evidence:** [data findings](../docs/data_findings.md) reconciliation table; [runtime report](../docs/runtime_report.md) §3.
- **Related:** [data findings](../docs/data_findings.md) F-04, F-08, F-09; [ADR-002](ADR-002-table-layout.md) (layout); [ADR-005](ADR-005-contracts-and-write-audit-publish.md) (write-audit-publish); [runbook](../runbooks/recovery.md).

## Decision

**Events keep the first copy of each `event_id`; order lines keep the latest
export.** Removed copies go to `curated.quarantine` with a reason, and
Finance's corrections are merged on the `staging` branch before publishing
(write-audit-publish, ADR-005), with before/after Iceberg tags.

### The rules in detail

1. **Events: the first copy wins.** Events are unique by `event_id`, and the
   first copy to arrive wins. "First" means earliest arrival folder, then
   file name. That is deterministic, so a single-month reprocess keeps exactly the row a full rebuild
   keeps. `copies_received` on every curated event records how many copies
   came, and the reconciliation counts removed duplicates from it.

   The copies left out are not thrown away. Each goes to `curated.quarantine`
   with reason `duplicate_event_copy`, the file it came from and the file of
   the copy that was kept. To find them, only the files that hold a dropped
   copy are read again (one file in this history), not the whole history.

   Two copies with the same id and different content stop the run
   (`raise_error`). An id that is not a reliable key is a question for the
   platform team, not something to settle by picking one.
2. **Order lines: the latest export wins.** Order lines are unique by
   `(order_id, line_no)`. The latest export wins, because a later export is
   the order system's later knowledge (final statuses). `export_copies`
   records the count. The older copies go to `curated.quarantine` with reason
   `superseded_by_later_export` and the export that replaced them. A
   re-export that changed money fields would also win; every profile run
   measures this (today: zero such lines).

   Ties (two copies of a line in one export file) are broken by a hash of the
   whole row, so the kept table and the quarantine always agree on which copy
   won (about 6 s on a full rebuild).
3. **Corrections are applied inside the same run, before publishing.** They
   are applied by `MERGE` on the staging branch, after the lines are written and before
   publication. Every row of the list gets exactly one outcome in
   `curated.finance_corrections`: `applied`, `duplicate_in_file`,
   `conflicting_amounts`, `no_matching_order_line` or `invalid`. Only
   `applied` rows change data. Conflicting amounts for one line are never
   guessed (there are none today). Orphans (corrections with no matching
   order line) are reported to Finance as a warning-level data-quality check, not a
   failure.
4. **Before and after are kept by Iceberg tags, not by copies of data.**
   Iceberg tags `finance-<raised_on>-before` / `-after` (and the moving
   `corrections-before` / `-after`) point at the snapshots on either side of
   the merge. They are created only after the run has published. A one-month
   run adds its own `finance-<raised_on>-<month>-before` / `-after` instead of
   moving the full rebuild's dated tags. They are retained for 10 years,
   so snapshot expiry never removes them. The original value also stays on
   every line (`discount_ghs_exported`), and since M002 so do the reason, list
   date and run (`correction_reason`, `correction_raised_on`,
   `corrected_in_run`).
5. **Corrections are re-applied on every rebuild and every reprocess of an
   affected month.** This is idempotent (setting a discount to Finance's value
   twice is the same as once). So no rebuild can silently drop them.

### Evidence

Measured on the full two-year Cohort-1 history (107,933,783 events, 5,302,360
order lines), on the Spark container (4 CPU / 6 GB):

* Every removed copy is kept, and the reconciliation balances: 528,371 event
  copies and 220,408 superseded order lines are in `curated.quarantine`, and
  `unexplained` is 0 for both sources ([data findings](../docs/data_findings.md),
  "Reconciliation").
* Finance's list: 1,852 of 1,859 rows applied; the 2 duplicate rows and the 5
  rows with no matching order line are reported, not guessed.
* The rejected window de-duplication shuffled 10.7 GB and spilled 69 GB on the
  full history ([runtime report](../docs/runtime_report.md) §3).

### History

- **2026-12-12:** first version. Removed copies were dropped and only counted (Alternative F).
- **2026-12-15:** removed copies are kept in `curated.quarantine` with a reason.
- **2026-12-16:** the Finance tags are created only after the run has published. Before that they were set during the run, so a run that then failed its checks would have left them on unpublished data.
- **2026-12-17:** a one-month run adds its own month-named tags instead of moving the full rebuild's dated tags (runtime report §5, "Robustness review, 17 December").
- **2026-12-19:** ties between two copies of a line in one export file are broken by a hash of the whole row (runtime report §5, "Second robustness review").

## Alternatives considered

### Alternative A: `dropDuplicates(["event_id"])` or a window over full rows

- **How it would work:** let Spark drop repeated ids, or rank the copies of each id with a window over the full rows.
- **Why it is attractive:** one line of code; `dropDuplicates` was faster on the 25 % copy (runtime report §3d).
- **Why rejected:** it picks an arbitrary or sort-heavy copy. On the full history the window shuffled 10.7 GB and spilled 69 GB ([runtime report](../docs/runtime_report.md) §3; `evidence/stages/v1-window-dedupe-full-live-*.json`). Cost if chosen: 15+ min per rebuild, and non-deterministic lineage (a run cannot promise which copy it kept).

### Alternative B: keep all copies, de-duplicate in queries

- **How it would work:** load every copy and leave each query to remove repeats.
- **Why it is attractive:** nothing is removed at load time.
- **Why rejected:** every analyst query must remember; Black Friday 2025 doubled for anyone who forgets. Cost if chosen: wrong numbers in exactly the promotion Nana asked about.

### Alternative C: first export wins for orders

- **How it would work:** keep the first export of each order line, as for events.
- **Why it is attractive:** the same rule for both sources.
- **Why rejected:** it keeps 31,199 lines as "pending" that the later export shows as delivered, cancelled or returned. Of those, 1,891 were cancelled ([data findings](../docs/data_findings.md) F-08: pending to delivered 28,207, to cancelled 1,891, to returned 1,101). Cost if chosen: revenue of Nov 2025 over-stated by those 1,891 cancelled lines, still counted as pending sales.

### Alternative D: apply corrections in a separate later job

- **How it would work:** a second job merges Finance's list after the build has published.
- **Why it is attractive:** the build stays simpler.
- **Why rejected:** a window in which `main` shows uncorrected numbers, and a rebuild without the second job silently drops them. Cost if chosen: two versions of the truth in circulation.

### Alternative E: write corrected values only, no tags

- **How it would work:** overwrite the discount and keep no marker of the earlier state.
- **Why it is attractive:** less to manage.
- **Why rejected:** "before" figures would need a replay of old code. Cost if chosen: the auditor's question is unanswerable from the table itself.

### Alternative F: drop removed copies without keeping them (the first version)

- **How it would work:** remove duplicate copies and keep only their count.
- **Why it is attractive:** the counts reconcile, and nothing extra is stored.
- **Why rejected:** the rows themselves are gone: an auditor cannot see which copy was dropped or what it said without re-reading the raw files. Cost if chosen: evidence that exists only as a number.

### Alternative G: apply orphans and duplicates "best effort"

- **How it would work:** apply every row of Finance's list as far as it can be matched.
- **Why it is attractive:** nothing in Finance's list is left unapplied.
- **Why rejected:** orphans have no line to attach to. A duplicate applied twice is harmless today, but a conflicting pair would be a guess. Cost if chosen: silent, unexplainable adjustments.

## Consequences

- **What this buys:** nothing that is removed is lost, and readers never see uncorrected lines, because the merge happens before `main` moves (write-audit-publish, ADR-005; [runbook](../runbooks/recovery.md)). The auditor's question is one query for each side (`VERSION AS OF 'finance-2026-09-18-before'`), and a third shows which lines changed and why.
- **What this costs:** the quarantine stores every removed copy (528,371 event copies and 220,408 order lines today), and one extra file is read again to find the dropped event copies. The tie-break costs about 6 s on a full rebuild. Corrections are re-applied on every rebuild and every reprocess of an affected month.
- **What it costs the client if I am wrong:** if a later export were not the better one, the latest-export rule would replace good order lines with worse ones; the older copies stay in the quarantine with the export that replaced them, so the change can be traced and reversed. Today no re-export changes a money field (every profile run measures this).
- **What would make me revisit this:** two copies of one event id with different content (the run stops, `raise_error`); a re-export that changes money fields; conflicting amounts for one line in Finance's list. Finance's list is an input like the exports: a new list file means a new run and a new pair of tags, and the old pair stays.

## What this survives

- **A reconciliation that must balance:** the run stops if the number of copies removed differs from the number kept in the quarantine (`duplicate_copies_in_quarantine` in `audit.reconciliation`). Removed copies are evidence, not rule failures, so the quarantine-rate checks do not count them. The read-only validation of the final tables found 0 unexplained and every removed duplicate in the quarantine (`evidence/logs/validation_2026-12-18.txt`).
- **Conflicting duplicate copies:** test `test_conflicting_copies_stop_the_job`.
- **Tied copies in one export file:** test `test_tied_copies_in_one_file_split_the_same_way_every_time`.
- **Month re-runs against the full rebuild:** six month runs on 19 December left the quarantine holding exactly the same rows, and both months verified identical ([runtime report](../docs/runtime_report.md) §5, `evidence/logs/hardening_2026-12-18.txt`).
- **A failed run after the merge:** the Finance tags are set only after publishing, so a run that fails its checks cannot leave them on unpublished data.
