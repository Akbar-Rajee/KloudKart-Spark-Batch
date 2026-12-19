# Decision records

Six major decisions, one file each. Every record has the same layout: a header
table (status, the decision in one line, evidence, the machine it was measured
on), then Context, Decision, Evidence, Alternatives and Consequences. Smaller
rules live in the document they belong to (data rules in
[data findings](../docs/data_findings.md), procedures in the
[runbook](../runbooks/recovery.md)).

| Record | Question | Decision | Status |
|---|---|---|---|
| [ADR-001](ADR-001-distributed-processing.md) | Is distributed processing justified, today and at three times the volume? | Yes, a distributed engine today: Spark on one machine. | Accepted, 2026-12-12 (revised 2026-12-15 after re-running the pipeline on the regenerated history; revised 2026-12-18 after testing DuckDB on merged files; figures updated 2026-12-19) |
| [ADR-002](ADR-002-table-layout.md) | Layout of the curated tables (partitioning, file size, compression, order) | Curated tables are partitioned by month, written as 128 MB zstd files with a hash distribution. | Accepted (revised once by measurement, see "History"), 2026-12-12 (revised 2026-12-15: M006 monthly partitions) |
| [ADR-003](ADR-003-duplicates-and-corrections.md) | How duplicates and Finance's corrections are applied | Events keep the first copy of each `event_id`; order lines keep the latest export. | Accepted, 2026-12-12 (revised 2026-12-15: removed copies are kept in the quarantine; 2026-12-19: tie-break) |
| [ADR-004](ADR-004-uneven-work.md) | Uneven work across tasks (skew) | Never shuffle on a hot key: broadcast the small side and pre-aggregate. | Accepted, 2026-12-12 (updated 2026-12-17: month write split, final figures; 2026-12-19: bounded correction MERGE) |
| [ADR-005](ADR-005-measuring-lift.md) | How a promotion's effect is measured | A promotion's lift is its window's revenue against the same clock window on comparable ordinary days. | Accepted, 2026-12-12 |
| [ADR-006](ADR-006-contracts-and-write-audit-publish.md) | Schema contracts and write-audit-publish | Every raw file must match a schema contract before anything is written, and every run writes to a `staging` branch, audits it, then fast-forwards `main`. | Accepted, 2026-12-12 (updated 2026-12-15 to 2026-12-17: mart reconciliation, robustness, lateness check) |
