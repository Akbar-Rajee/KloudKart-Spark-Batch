# Decision records

Five architecture decisions, one file each. Every record follows the shared ADR
template: Status, Date and Decision owner, then Context, Decision,
Alternatives considered, Consequences and What this survives. The evidence
behind each decision sits under its Decision heading, and the machine it was
measured on under its Context heading. Smaller rules live in the document they
belong to (data rules and the lift method in
[data findings](../docs/data_findings.md), procedures in the
[runbook](../runbooks/recovery.md)).

## In one line each

- **[ADR-001](ADR-001-distributed-processing.md):** Spark on one 4-CPU / 6 GB machine meets today's targets where Pandas and DuckDB fail; at 3x the volume, scale up to one larger machine before pricing a cluster.
- **[ADR-002](ADR-002-table-layout.md):** curated tables are partitioned by month as 128 MB zstd files, unsorted for events, because daily partitions and sorting cost more than they saved on the measured queries.
- **[ADR-003](ADR-003-duplicates-and-corrections.md):** first copy wins for events, latest export wins for order lines, every removed copy is quarantined with a reason, and Finance's corrections are merged before publishing with before/after tags.
- **[ADR-004](ADR-004-uneven-work.md):** small sides are broadcast and hot-key aggregations pre-aggregated, so no stage waits on one skewed task; AQE skew-join stays on as the safety net.
- **[ADR-005](ADR-005-contracts-and-write-audit-publish.md):** schema contracts stop a changed export before anything is written, and write-audit-publish means a failed run never reaches `main`.

## Index

| Record | Question | Decision | Status |
|---|---|---|---|
| [ADR-001](ADR-001-distributed-processing.md) | Is distributed processing justified, today and at three times the volume? | Yes, a distributed engine today: Spark on one machine. At 3x, one larger machine before any cluster. | Accepted, 2026-12-12 (amended 2026-12-19) |
| [ADR-002](ADR-002-table-layout.md) | Layout of the curated tables (partitioning, file size, compression, order) | Curated tables are partitioned by month, written as 128 MB zstd files with a hash distribution. | Accepted, 2026-12-12 (amended 2026-12-15) |
| [ADR-003](ADR-003-duplicates-and-corrections.md) | How duplicates and Finance's corrections are applied | Events keep the first copy of each `event_id`; order lines keep the latest export. | Accepted, 2026-12-12 (amended 2026-12-19) |
| [ADR-004](ADR-004-uneven-work.md) | Uneven work across tasks (skew) | Never shuffle on a hot key: broadcast the small side and pre-aggregate. | Accepted, 2026-12-12 (amended 2026-12-19) |
| [ADR-005](ADR-005-contracts-and-write-audit-publish.md) | Schema contracts and write-audit-publish | Every raw file must match a schema contract before anything is written, and every run writes to a `staging` branch, audits it, then fast-forwards `main`. | Accepted, 2026-12-12 (amended 2026-12-17) |

Each record lists its own amendments, dated, in a "History" sub-section at
the end of its Decision.

## Numbering

How a promotion's lift is measured was ADR-005 until 19 December. It is a
method for reading the data, not an architecture decision, so it now lives in
[data findings](../docs/data_findings.md), "How lift is measured", in full.
On 19 December the records were renumbered without gaps: contracts and
write-audit-publish, until then ADR-006, became ADR-005.
