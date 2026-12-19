# ADR-003: How duplicates and Finance's corrections are applied

| | |
|---|---|
| **Status** | Accepted, 2026-12-12 (revised 2026-12-15: removed copies are kept in the quarantine; 2026-12-19: tie-break) |
| **Decision** | **Events keep the first copy of each `event_id`; order lines keep the latest export.** Removed copies go to the quarantine with a reason, and Finance's corrections are merged on the staging branch before publishing, with before/after tags. |
| **Evidence** | [data findings](../docs/data_findings.md) reconciliation table; [runtime report](../docs/runtime_report.md) §3 |
| **Measured on** | Spark container 4 CPU / 6 GB (Spark 4.1.2, Iceberg 1.11.0); host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |
| **Deciders** | data engineer (author); reviewed against Finance's correction list of 2026-09-18 |
| **Related** | [data findings](../docs/data_findings.md) F-04, F-08, F-09; [ADR-002](ADR-002-table-layout.md) (layout); [ADR-006](ADR-006-contracts-and-write-audit-publish.md) (write-audit-publish); [runbook](../runbooks/recovery.md) |

## Context

The exports contain three kinds of "the same fact appears more than once", and
one list of facts that must override what the exports say:

| What | Size (full history) | Evidence |
|---|---|---|
| Re-sent events: the platform re-sent 9-13 Feb 2026 (mostly 10-12 Feb) into `ingest_date=2026-02-16/part-00001-resend.parquet` | 528,371 event ids twice, byte-identical payloads; FS2602B's window is inside them (+4,857 purchase events if not removed) | profile `duplicate_event_ids`: n=2, variants=1; impact `promos_with_resent_purchase_events` |
| Re-exported order month: November 2025 exported on 2025-12-02 and again on 2026-01-05 | 220,408 order lines twice; 31,199 of them changed status (pending -> delivered/cancelled/returned); no quantity, price, discount or time differs | profile `order_line_copies`, `reexport_status_transitions` |
| Finance's correction list | 1,859 rows: 1,852 apply, 2 exact duplicate rows, 5 refer to order lines that exist in no export ("customer complaint refund") | profile `corrections_summary`, `corrections_exact_duplicate_rows` |

Nana must be able to show an auditor the figures before and after the
corrections, and Finance later asked that every corrected line say why.

## Decision

1. Events are unique by `event_id`, and the first copy to arrive wins. "First"
   means earliest arrival folder, then file name. That is deterministic, so a
   single-month reprocess keeps exactly the row a full rebuild keeps.
   `copies_received` on every curated event records how many copies came, and
   the reconciliation counts removed duplicates from it. The copies left out
   are not thrown away: each goes to `curated.quarantine` with reason
   `duplicate_event_copy`, the file it came from and the file of the copy that
   was kept. To find them, only the files that hold a dropped copy are read
   again (one file in this history), not the whole history. Two copies with the
   same id and different content stop the run (`raise_error`): an id that is
   not a reliable key is a question for the platform team, not something to
   settle by picking one.
2. Order lines are unique by `(order_id, line_no)`, and the latest export wins,
   because a later export is the order system's later knowledge (final
   statuses). `export_copies` records the count. The older copies go to
   `curated.quarantine` with reason `superseded_by_later_export` and the export
   that replaced them. A re-export that changed money
   fields would also win; every profile run measures this (today: zero such
   lines).
   Ties (two copies of a line in one export file) are broken by a hash of the
   whole row, so the kept table and the quarantine always agree on which copy
   won (added 19 December, about 6 s on a full rebuild).
3. Corrections are applied by `MERGE` on the staging branch, after the lines are
   written and before publication, inside the same run. Every row of the list
   gets exactly one outcome in `curated.finance_corrections`: `applied`,
   `duplicate_in_file`, `conflicting_amounts`, `no_matching_order_line` or
   `invalid`. Only `applied` rows change data. Conflicting amounts for one line
   are never guessed (there are none today). Orphans are reported to Finance as
   a warning-level DQ check, not a failure.
4. Before and after are kept by Iceberg tags, not by copies of data.
   `finance-<raised_on>-before` / `-after` (and the moving `corrections-before`
   / `-after`) point at the snapshots on either side of the merge. They are
   created only after the run has published (16 December 2026: before that,
   they were set during the run, so a run that then failed its checks would
   have left them on unpublished data). A one-month run adds its own
   `finance-<raised_on>-<month>-before` / `-after` instead of moving the
   full rebuild's dated tags (17 December 2026). They are retained for 10 years, so
   snapshot expiry never removes them. The original
   value also stays on every line (`discount_ghs_exported`), and since M002 so
   do the reason, list date and run (`correction_reason`,
   `correction_raised_on`, `corrected_in_run`).
5. Corrections are re-applied on every rebuild and every reprocess of an
   affected month. This is idempotent (setting a discount to Finance's value
   twice is the same as once), so no rebuild can silently drop them.

## Evidence

Measured on the full two-year Cohort-1 history (107,933,783 events, 5,302,360 order lines):

* Every removed copy is kept, and the reconciliation balances: 528,371 event
  copies and 220,408 superseded order lines are in `curated.quarantine`, and
  `unexplained` is 0 for both sources ([data findings](../docs/data_findings.md),
  "Nothing is thrown away").
* Finance's list: 1,852 of 1,859 rows applied; the 2 duplicate rows and the 5
  rows with no matching order line are reported, not guessed.
* The rejected window de-duplication shuffled 10.7 GB and spilled 69 GB on the
  full history ([runtime report](../docs/runtime_report.md) §3).

## Alternatives rejected

| Alternative | Why not | Cost if we had chosen it |
|---|---|---|
| `dropDuplicates(["event_id"])` / window over full rows | Picks an arbitrary or sort-heavy copy; on the full history the window shuffled 10.7 GB and spilled 69 GB ([runtime report](../docs/runtime_report.md) §3; `evidence/stages/v1-window-dedupe-full-live-*.json`) | 15+ min per rebuild, non-deterministic lineage |
| Keep all copies, de-duplicate in queries | Every analyst query must remember; Black Friday 2025 doubled for anyone who forgets | Wrong numbers in exactly the promotion Nana asked about |
| First export wins for orders | Keeps 31,199 lines as "pending" that are known to be delivered, cancelled or returned | Revenue of Nov 2025 over-stated by the 1,891 pending lines later cancelled |
| Apply corrections in a separate later job | A window in which `main` shows uncorrected numbers; a rebuild without the second job silently drops them | Two versions of the truth in circulation |
| Write corrected values only, no tags | "Before" figures would need a replay of old code | Auditor question unanswerable from the table itself |
| Drop removed copies without keeping them (the first version) | The counts reconcile, but the rows themselves are gone: an auditor cannot see which copy was dropped or what it said without re-reading the raw files | Evidence that exists only as a number |
| Apply orphans/duplicates "best effort" | Orphans have no line to attach to; a duplicate applied twice is harmless today, but a conflicting pair would be a guess | Silent, unexplainable adjustments |

## Consequences

* Nothing that is removed is lost. The reconciliation stops the run if the
  number of copies removed differs from the number kept in the quarantine
  (`duplicate_copies_in_quarantine` in `audit.reconciliation`). Removed copies
  are evidence, not rule failures, so the quarantine-rate checks do not count
  them.

* Readers never see uncorrected lines, because the merge happens before `main`
  moves (write-audit-publish, ADR-006; [runbook](../runbooks/recovery.md)).
* The auditor's question is one query for each side (`VERSION AS OF
  'finance-2026-09-18-before'`), and a third shows which lines changed and why.
* Finance's list is an input like the exports: a new list file means a new run
  and a new pair of tags, and the old pair stays.
