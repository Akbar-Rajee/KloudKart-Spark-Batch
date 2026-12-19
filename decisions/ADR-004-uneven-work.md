# ADR-004: Uneven work across tasks (skew)

| | |
|---|---|
| **Status** | Accepted, 2026-12-12 (updated 2026-12-17: month write split over the cores, final figures; 2026-12-19: bounded correction MERGE) |
| **Decision** | **Never shuffle on a hot key: broadcast the small side and pre-aggregate.** Adaptive skew handling stays on as a safety net; writes use a hash distribution; the uneven input splits are accepted because they cost no wall time today. |
| **Evidence** | `evidence/skew/skew_experiments.md`; [runtime report](../docs/runtime_report.md) §3-4 |
| **Measured on** | Spark container 4 CPU / 6 GB (Spark 4.1.2, Iceberg 1.11.0); host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |
| **Deciders** | data engineer (author) |
| **Related** | [ADR-002](ADR-002-table-layout.md) (layout), [ADR-003](ADR-003-duplicates-and-corrections.md) (duplicates), [runtime_report.md](../docs/runtime_report.md) §3-4, `evidence/stages/tuned-full-v2.md`, `evidence/stages/tuned-full-under-swap.md`, `evidence/skew/skew_experiments.md`, [data_findings.md](../docs/data_findings.md) D-8 |

## Context

The build runs on one box: 4 cores, 6 GB, `local[4]`. A stage is only as fast
as the slowest of its last four tasks, so one task doing ten times the work of
the others can leave three cores idle. Uneven work can come from three places
in this data. We measured each one rather than assuming.

| Source | Size | Where it could hurt |
|---|---|---|
| A hot key. Product 10121 carries 17.2 % of all events in this history (D-8: genuine popularity, not an error); in the earlier generation the skew test below ran on, product 10558 carried 12.8 %. Customer 100001, the bulk buyer, carries a large share of order lines (F-11). | 4.05 M of 31.6 M events in the last 6 months | any shuffle keyed on `product_id` or `customer_id` |
| Uneven input splits. 30 legacy files hold 35.3 M rows in 1 M-row row groups; the platform era is 9,196 files (9,203 in this history: 356 daily and 8,847 micro-batch) from 3.5 KB (1 row) to 6.4 MB (430 k rows), median 34 KB. Spark packs files into splits by bytes (plus a 1 MB "open cost" per file), not by rows. | 18 of the 89 scan tasks read 88 % of the rows | the raw scan and the key scan (events phase) |
| The write's shuffle. Iceberg clusters rows by partition before writing; with a range distribution it first samples the input to find boundaries. | 4.5 GB shuffled in a rebuild | the curated events write |

## Decision

1. Never shuffle on a hot key; broadcast the small side instead. The
   catalogue (1,200 rows), the promotion calendar, the duplicate-id list
   (~430 k ids) and the bulk-buyer list are always joined with an explicit
   `broadcast()` (`src/kloudkart/events.py`, `orders.py`, `marts.py`,
   `quality.py`). Aggregations over a hot key (`groupBy("customer_id")` for
   the bulk-buyer rule) are partial: each task pre-aggregates its own rows
   before the shuffle, so the hot key arrives as four rows, not four million.
2. Keep adaptive execution on with skew-join splitting
   (`src/kloudkart/session.py`, profile `tuned`): `adaptive.enabled`,
   `skewJoin.enabled`, `coalescePartitions.enabled`, advisory size 32 MB (128 MB until the 16 December tuning, runtime report §5),
   64 shuffle partitions. It is the safety net for a join someone adds later
   on a skewed key. The explicit broadcasts above mean it is not needed today.
3. Write with a hash distribution, not a range distribution (migration M003).
   Range costs two extra full scans of the input for sampling and produced the
   slowest stage of the first build. Hash on the partition value (one month =
   one task group) is enough for the layout ADR-002 chose, because there is no
   sort order inside files to honour.
4. Accept the uneven input splits. They do not cost wall-clock time at today's
   volume (see below), and the fix (a smaller `maxPartitionBytes`) would add
   tasks to every other read.

## Evidence

**Hot key: what a shuffle join on `product_id` would do** (6 months, 31.6 M
full-width events, `src/bench/skew.py` via `python kk.py skew`, app
`local-1797070537287`):

| variant | wall s | join-stage tasks | task p50 ms | task max ms | max / p50 | biggest partition MB | spill to disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|
| sort-merge join, adaptive off | 67.3 | 64 | 1,169 | 22,434 | **19.2** | 112.5 | 209 |
| sort-merge join, adaptive skew-join on | 56.7 | 44 | 2,387 | 5,642 | 2.4 | 38.5 | 0 |
| **broadcast join (what the pipeline does)** | **30.0** | 19 (scan) | 6,852 | 7,816 | 1.1 | no shuffle | 0 |
| count by product (partial aggregation) | 1.6 | 19 (scan) | 290 | 551 | 1.9 | 0.2 total | 0 |

The hot product's partition is 112 MB against a median of 8 MB. Its task runs
22 s while the rest finish in about 1 s, and it is the only task that spills.
Adaptive skew-join splits it (38.5 MB max) and removes the spill, but the join
still shuffles every row. The broadcast removes the shuffle altogether and
halves the time. A first version of this experiment carried only `product_id`
through the shuffle (Spark pruned the other columns) and showed almost no
skew. Skew is about bytes per task, so we re-ran it with full-width rows, as
the pipeline's own joins carry them.

**Uneven input splits: real, but free at this volume.** Stage 40 of the full
rebuild (the key scan, `tuned-full-v2.md`) has 89 tasks: median 1.5 s and
177 k rows, max 72 s and 6.8 M rows. The 18 heavy tasks are splits full of
large files (legacy months and the busiest platform days). The 71 light ones
are bundles of ~100 tiny micro-batch files each, whose 1 MB open cost fills the
128 MB split long before their rows do. The test that matters is whether the
stage waited on its stragglers. The tasks' run times add up to 1,046 s, and
1,046 s / 4 cores = 262 s, which is exactly the stage's wall time (262 s).
The scheduler kept all four cores busy to the end (heavy tasks started first,
light ones filled the gaps), so the skew ratio of 49 cost nothing. The same
holds for stage 50 (the write's map side, 257 s). Each heavy task spills
70-87 MB. That is the one real cost, and it is small.

When this would change: at 3x the volume the heavy splits stay 128 MB (the
split size is fixed) and there are just three times more of them, so the
balance holds ([ADR-001](ADR-001-distributed-processing.md) measures the 3x
run). If a future export arrived as a few very large files, the last task
would start late and run alone. The signal to watch is the stage report's
"cores busy" column (sum of task time over stage time x 4, printed by
`python kk.py stage-report`) falling well below 1. The fix is
`spark.sql.files.maxPartitionBytes=32m` for the raw read only.

**The write's shuffle: range distribution was the worst stage of v1.** In the
first full build (`tuned-full-under-swap.md`), the events table was declared
`WRITE ORDERED BY`, which silently sets `write.distribution-mode=range`. Two
sampling stages re-read all the raw files (stages 50 and 51: 163 s + 126 s),
then the range-partitioned write ran 21 tasks of 87-107 s each that spilled
3.3 GB to disk (stage 54: 460 s). With M003 (hash distribution, no sort order)
the write is stage 52 of v2: 25 tasks, 217 s, no spill, and the sampling
stages are gone. Events phase: 1,434 s of stage time down to 832 s. Whole
rebuild: 29.4 min (under host swap) down to 18.5 min (1,108 s, run `e5ed28`).

One month is one partition, and Iceberg's hash distribution sends a partition
to one task: a month run's events write used 1 of 4 cores (23.8 s). Month runs
now pass a 64 MB advisory partition size, so the write splits over the cores
(2026-03: 197.5 s -> 162.8-170.1 s job time, output identical; 146.2-150.4 s on 19 December
once the correction MERGE was bounded to the month; runtime report §5).

## Alternatives considered

* Salting the hot key (adding a random suffix and joining against a
  replicated lookup). Only needed when the small side cannot be broadcast.
  Here it always can, and salting adds code that every future reader must
  understand.
* Repartitioning raw input by rows (`repartition(n)` after the read). This
  costs a full shuffle of 108 M full-width rows to fix a problem that, as
  measured above, costs no wall time.
* Range distribution for the write, to get sorted files. Rejected in ADR-002
  on query evidence (no pruning gain), and here on cost.

## Consequences

* Any new join on events or order lines must state its strategy: broadcast if
  the other side is a lookup (it always has been so far), otherwise rely on
  adaptive skew-join and check the stage report's skew column.
  [querying.md](../docs/querying.md) says the same for analysts' ad-hoc queries.
* The skew-join threshold is Spark's default (256 MB) in the pipeline. At
  today's volume no shuffle partition reaches it. The experiment lowered it to
  16 MB for a 6-month sample, and that scaling is recorded in the script.
* The input split imbalance is accepted and monitored, not fixed.
