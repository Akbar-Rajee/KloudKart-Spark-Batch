# ADR-004: Never shuffle on a hot key: broadcast the small side, pre-aggregate, and keep AQE skew-join as the safety net

- **Status:** Accepted (amended 2026-12-19)
- **Date:** 2026-12-12
- **Decision owner:** Akbar Rajee (data engineer)

## Context

The build runs on one box: 4 cores, 6 GB, `local[4]`. A stage is only as fast
as the slowest of its last four tasks, so one task doing ten times the work of
the others leaves three cores idle. With the full rebuild only just inside its
20-minute target ([ADR-001](ADR-001-distributed-processing.md)), skew could
push it over. Uneven work can come from three places in this data. We
measured each one rather than assuming.

| Source | Size | Where it could hurt |
|---|---|---|
| A hot key: one product carries far more events than any other. In the 6-month sample the skew test below ran on (earlier generation of the history), product 10558 carries 12.8 %. In the current history the hottest product is 10121, with 17.2 % of all events ([data findings](../docs/data_findings.md) D-8: genuine popularity, not an error). Customer 100001, the bulk buyer, carries a large share of order lines (F-11). | product 10558: 4.05 M of the sample's 31.6 M events (12.8 %) | any shuffle keyed on `product_id` or `customer_id` |
| Uneven input splits. 30 legacy files hold 35.3 M rows in 1 M-row row groups; the platform era is 9,196 files (9,203 in this history: 356 daily and 8,847 micro-batch) from 3.5 KB (1 row) to 6.4 MB (430 k rows), median 34 KB. Spark packs files into splits by bytes (plus a 1 MB "open cost" per file), not by rows. | 18 of the 89 scan tasks read 88 % of the rows | the raw scan and the key scan (events phase) |
| The write's shuffle. Iceberg clusters rows by partition before writing; with a range distribution it first samples the input to find boundaries. | 4.5 GB shuffled in a rebuild | the curated events write |

### Machine, evidence and related records

- **Measured on:** Spark container 4 CPU / 6 GB (Spark 4.1.2, Iceberg 1.11.0); host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2).
- **Evidence:** `evidence/skew/skew_experiments.md`; [runtime report](../docs/runtime_report.md) §3-4; `evidence/stages/tuned-full-v2.md`, `evidence/stages/tuned-full-under-swap.md`.
- **Related:** [ADR-002](ADR-002-table-layout.md) (layout), [ADR-003](ADR-003-duplicates-and-corrections.md) (duplicates), [data_findings.md](../docs/data_findings.md) D-8.

## Decision

**Never shuffle on a hot key: broadcast the small side and pre-aggregate.**
AQE skew-join stays on as a safety net, writes use a hash distribution, and
the uneven input splits are accepted because they cost no wall time today.

### The rules in detail

1. **Never shuffle on a hot key; broadcast the small side instead.** The
   catalogue (1,200 rows), the promotion calendar, the duplicate-id list
   (~430 k ids) and the bulk-buyer list are always joined with an explicit
   `broadcast()` (`src/kloudkart/events.py`, `orders.py`, `marts.py`,
   `quality.py`). Aggregations over a hot key (`groupBy("customer_id")` for
   the bulk-buyer rule) are partial: each task pre-aggregates its own rows
   before the shuffle. So the hot key arrives as four rows, not four million.
2. **Keep adaptive execution (AQE) on, with skew-join splitting**
   (`src/kloudkart/session.py`, profile `tuned`): `adaptive.enabled`,
   `skewJoin.enabled`, `coalescePartitions.enabled`, 64 shuffle partitions,
   and an advisory partition size of 32 MB. AQE (Spark's adaptive query
   execution) re-plans a query between stages from the sizes it has actually
   seen; skew-join splitting cuts an oversized join partition into pieces.
   It is the safety net for a join someone adds later on a skewed key. The
   explicit broadcasts above mean it is not needed today.

   Two different "advisory sizes" are in play, and they do different jobs:

   - **32 MB, every job:** the size AQE merges small shuffle partitions up
     to. At 128 MB the duplicate-key stage got only 4 tasks on the 25 % copy
     and spilled 0.41 GB (1.62 GB in 13 tasks at full scale); at 32 MB it gets
     16 tasks, no spill and 30 % less CPU time, and the marts phase halved
     (`src/kloudkart/session.py`, runtime report §5).
   - **64 MB, month runs only:** the file size Iceberg aims for when it
     splits the month's events write over several tasks (rule 3 and "The
     month write" below). One month is one partition, so without it the
     write runs on one core. Full rebuilds do not set it: their 25 months
     already spread over the cores (`spark.kk.month_write_partition_bytes`,
     `src/kloudkart/events.py`).
3. **Write with a hash distribution, not a range distribution** (migration
   M003). Range costs two extra full scans of the input for sampling, and it
   produced the slowest stage of the first build (below; the sorted files it
   was for are rejected on query evidence in
   [ADR-002](ADR-002-table-layout.md), Alternative D). Hash on the partition value
   (one month = one task group) is enough for the layout ADR-002 chose,
   because there is no sort order inside files to honour.
4. **Accept the uneven input splits.** They do not cost wall-clock time at
   today's volume (see below). The fix (a smaller `maxPartitionBytes`) would
   add tasks to every other read.

### Evidence: hot key

**What a shuffle join on `product_id` would do** (6 months, 31.6 M full-width
events, `src/bench/skew.py` via `python kk.py skew`, app
`local-1797070537287`, Spark container 4 CPU / 6 GB):

| variant | wall s | join-stage tasks | task p50 ms | task max ms | max / p50 | biggest partition MB | spill to disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|
| sort-merge join, adaptive off | 67.3 | 64 | 1,169 | 22,434 | **19.2** | 112.5 | 209 |
| sort-merge join, adaptive skew-join on | 56.7 | 44 | 2,387 | 5,642 | 2.4 | 38.5 | 0 |
| **broadcast join (what the pipeline does)** | **30.0** | 19 (scan) | 6,852 | 7,816 | 1.1 | no shuffle | 0 |
| count by product (partial aggregation) | 1.6 | 19 (scan) | 290 | 551 | 1.9 | 0.2 total | 0 |

The hot product's partition is 112 MB against a median of 8 MB. Its task runs
22 s while the rest finish in about 1 s, and it is the only task that spills.
Adaptive skew-join splits it (38.5 MB max) and removes the spill, but the
join still shuffles every row. The broadcast removes the shuffle altogether and halves the time.

A first version of this experiment carried only `product_id` through the
shuffle (Spark pruned the other columns) and showed almost no skew. Skew is
about bytes per task, so we re-ran it with full-width rows, as the pipeline's
own joins carry them.

### Evidence: uneven input splits, real but free at this volume

Stage 40 of the full rebuild (the key scan, `tuned-full-v2.md`) has 89 tasks:
median 1.5 s and 177 k rows, max 72 s and 6.8 M rows. The 18 heavy tasks are
splits full of large files (legacy months and the busiest platform days). The
71 light ones are bundles of ~100 tiny micro-batch files each, whose 1 MB open
cost fills the 128 MB split long before their rows do.

The test that matters is whether the stage waited on its stragglers. The
tasks' run times add up to 1,046 s, and 1,046 s / 4 cores = 262 s, which is
exactly the stage's wall time (262 s). The scheduler kept all four cores busy
to the end (heavy tasks started first, light ones filled the gaps), so the
skew ratio of 49 cost nothing. The same holds for stage 50 (the write's map
side, 257 s). Each heavy task spills 70-87 MB. That is the one real cost, and
it is small.

When this would change: at 3x the volume the heavy splits stay 128 MB (the
split size is fixed) and there are just three times more of them, so the
balance holds ([ADR-001](ADR-001-distributed-processing.md) measures the 3x
run). If a future export arrived as a few very large files, the last task
would start late and run alone. The signal to watch is the stage report's
"cores busy" column (sum of task time over stage time x 4, printed by
`python kk.py stage-report`) falling well below 1. The fix is
`spark.sql.files.maxPartitionBytes=32m` for the raw read only.

### Evidence: the write's shuffle, range distribution was the worst stage of v1

In the first full build (`tuned-full-under-swap.md`), the events table was
declared `WRITE ORDERED BY`, which silently sets
`write.distribution-mode=range`. Two sampling stages re-read all the raw files
(stages 50 and 51: 163 s + 126 s). Then the range-partitioned write ran 21
tasks of 87-107 s each that spilled 3.3 GB to disk (stage 54: 460 s). With
M003 (hash distribution, no sort order) the write is stage 52 of v2: 25 tasks,
217 s, no spill, and the sampling stages are gone. Events phase, like for like:
1,434 s of stage time down to 832 s (`tuned-full-under-swap.md` against
`tuned-full-v2.md`).

**The month write.** One month is one partition, and Iceberg's hash
distribution sends a partition to one task: a month run's events write used 1
of 4 cores (23.8 s). Month runs now pass Iceberg a 64 MB advisory partition
size, so the write splits over the cores (2026-03: 197.5 s -> 162.8-170.1 s
job time, output identical; 146.2-150.4 s once the correction MERGE was
bounded to the month; runtime report §5).

### History

- **2026-12-16:** AQE's advisory partition size lowered from 128 MB to 32 MB (runtime report §5).
- **2026-12-17:** month runs split their events write over the cores (64 MB advisory size); final figures.
- **2026-12-19:** the Finance correction MERGE bounded to the month's order-time range: month 2026-03 at 146.2-150.4 s.

## Alternatives considered

### Alternative A: salting the hot key

- **How it would work:** add a random suffix to the hot key (salting), so its rows spread over many tasks, and join against a lookup copied once per suffix.
- **Why it is attractive:** it spreads one hot key over many tasks, even when the other side is large.
- **Why rejected:** it solves a problem we do not have, at the price of harder code. It is only needed when the small side cannot be broadcast. Here it always can, and salting adds code that every future reader must understand.

### Alternative B: repartitioning raw input by rows

- **How it would work:** `repartition(n)` after the read, so every task gets the same number of rows.
- **Why it is attractive:** it removes the uneven input splits (skew ratio 49 in stage 40).
- **Why rejected:** it pays a large cost to fix something that costs nothing. It needs a full shuffle of 108 M full-width rows to fix a problem that, as measured above, costs no wall time.

### Alternative C: more shuffle partitions (128 instead of 64)

- **How it would work:** double `spark.sql.shuffle.partitions`, so each shuffle task gets half the data and a big partition is less likely to spill. (Range distribution for the write, the other option on the table, is covered by rule 3 and rejected in [ADR-002](ADR-002-table-layout.md), Alternative D.)
- **Why it is attractive:** one setting, no code change, and smaller tasks spill less.
- **Why rejected:** it does not help a hot key, because every row of one key still lands in one partition; only a broadcast, pre-aggregation or AQE's skew split does. Measured on the 25 % copy it was no faster: 386 s with 128 partitions against 375 s / 375 s for identical runs at 64 (401 s together with a hashed dedupe key; runtime report §5, `evidence/logs/optimise_ladder2_2026-12-16.log`). AQE already merges the 64 partitions down to 32 MB pieces where the data is small.

## Consequences

- **What this buys:** no single task holds up the job. With no shuffle on a hot key there is no straggler task: the broadcast join halves the time of a shuffle join on the hot product (30.0 s against 67.3 s) with no spill. Removing range sampling took the events phase from 1,434 s to 832 s of stage time.
- **What this costs:** every new join must say how it avoids the problem. Any new join on events or order lines must state its strategy: broadcast if the other side is a lookup (it always has been so far), otherwise rely on adaptive skew-join and check the stage report's skew column. [querying.md](../docs/querying.md) says the same for analysts' ad-hoc queries. The heavy input splits each spill 70-87 MB.
- **What it costs the client if I am wrong:** a slower rebuild, not wrong numbers. If a lookup grows too big to broadcast, or a new join lands on a hot key, a stage waits on one task and the rebuild slows. The adaptive skew-join stays on as the safety net. The skew-join threshold is Spark's default (256 MB) in the pipeline. At today's volume no shuffle partition reaches it. The experiment lowered it to 16 MB for a 6-month sample, and that scaling is recorded in the script.
- **What would make me revisit this:** the stage report showing cores sitting idle. That is the "cores busy" column falling well below 1 (for example a future export as a few very large files); then set `spark.sql.files.maxPartitionBytes=32m` for the raw read only. The input split imbalance is accepted and monitored, not fixed.

## What this survives

- **A hot product in a real shuffle join:** the skew test with full-width rows (`evidence/skew/skew_experiments.md`, app `local-1797070537287`).
- **The full history at 1x:** stage 40 and stage 50 keep all four cores busy to the end (`evidence/stages/tuned-full-v2.md`, `evidence/stages/full-2026-12-16-final.md`).
- **Three times the volume:** the 3x key scan and events phase ran with the same split size ([ADR-001](ADR-001-distributed-processing.md), [runtime report](../docs/runtime_report.md) §7).
- **One-month runs on one partition:** the month write split over the cores, with output identical to the full rebuild (`verify-month 2026-03`, runtime report §5).
