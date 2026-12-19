# ADR-001: Is distributed processing justified, today and at three times the volume?

| | |
|---|---|
| **Status** | Accepted, 2026-12-12 (revised 2026-12-15 after re-running the pipeline on the regenerated history; revised 2026-12-18 after testing DuckDB on merged files; figures updated 2026-12-19 after the second robustness review) |
| **Decision** | **Yes, a distributed engine today: Spark on one machine.** Pandas fails at 3 % of the history. DuckDB fails on the raw files; on files merged per arrival folder it builds the core tables of the whole history in 13 minutes, but not at three times the volume on the same box. At three times the volume the first step is one larger machine, not a cluster. |
| **Evidence** | [runtime report](../docs/runtime_report.md) §1, §2, §6, §7; `evidence/baseline/`, `evidence/scale/` |
| **Measured on** | Spark container 4 CPU / 6 GB (Spark 4.1.2, Iceberg 1.11.0); host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |
| **Deciders** | data engineer (author), answering Nana's budget question ([memo](../docs/memo.md)) |
| **Related** | [runtime report](../docs/runtime_report.md) §1, §2, §6, §7; `evidence/baseline/`, `evidence/scale/`; [ADR-003](ADR-003-duplicates-and-corrections.md) (the dedupe algorithm every engine below runs); [ADR-004](ADR-004-uneven-work.md) (skew) |

## Context

Two years of history: 107,933,783 raw events in 9,233 Parquet files (2.05 GB
compressed) and 5,302,360 order lines. Options A, B and the 3x scaling below
were measured on 12 December on an earlier generation of the history of the
same size (107,972,662 events in 9,226 files); option C was measured on both
([runtime report](../docs/runtime_report.md), "Which history each measurement
used"). The targets are a full rebuild in under
20 minutes and one month in under 3 minutes, on "the lab machine": one box with
4 CPU and 6 GB for the job. Nana wants to know whether she must pay for a
cluster, now or when volume triples.

"Distributed processing" covers two separate things:

1. a distributed engine (Spark), which splits work into bounded tasks that spill
   to disk, so memory use does not grow with the data;
2. distributed hardware, meaning a cluster of machines.

The engine can run on one machine (`local[4]`), so we answer the question for
each separately.

## Decision

1. A distributed engine: yes, today. Pandas cannot hold the history, and
   DuckDB fails on the ~9,230 raw files. Merged into 459 files, DuckDB does
   build the curated tables and promotion figures of the whole history on the
   6 GB box (746 s and 774 s, plus 129 s for the merge, identical to Spark;
   runtime report §6), but only with more than 8 GB of spill, and at 3x it ran
   out of memory in the events write on the same box. (Spark on that box also
   fails at 3x: measured on 19 December, its full rebuild was killed by the
   memory limit after the events phase; see below. Neither engine does 3x on
   6 GB.) It is also the core build only: no Iceberg tables, quality
   gate or month re-run. So it is a real cheaper option at today's volume, not
   a replacement for the volume Nana expects next year. Spark on one machine finishes and
   meets the month target at 1x at the median (164 s over 13 runs, 144–206 s;
   the 4 runs over 180 s ran on a thermally throttled CPU, same work). The full rebuild is marginal:
   18 min 28 s on the earlier generation; on this history a median of 1,118.1 s (18 min
   38 s, three quiet runs of the final code on 19 December, 1,112.3-1,122.6 s;
   1,138.6 s on 17 December), 77-88 s to spare, and over 20 minutes whenever other
   work shares the laptop's 4 cores.
   At 6 GB the box is also tight on memory: with the lab's 4 GB heap and
   nothing bounded, Java's memory outside the heap grew until full rebuilds
   were killed in the marts phase. Bounding it kept the 4 GB heap: native
   caps (direct 256 MB, metaspace 256 MB, code cache 128 MB, 512 KB stacks),
   `MALLOC_ARENA_MAX=2` for every job, and a startup guard that refuses to run
   unless the running JVM really has them. No run with all of them was
   killed; peak 5,616 of 6,144 MB. A narrower duplicate-key scan (identical
   output) and 32 MB post-shuffle partitions removed two spills and halved
   marts. Those were settings and code, not a reason for a cluster.
2. Distributed hardware: no, not today. Nothing in the 1x evidence needs a
   second machine: the job finishes in bounded memory and is CPU-bound. A
   cluster bought now would be paying for idle capacity. The miss on the full
   rebuild is a CPU and memory-headroom question on a 4-core, 6 GB box, which
   one larger machine answers more cheaply than several.
3. At 3x: the same code on a bigger single machine first. Both targets are
   missed on a 4-CPU / 6 GB box at 3x, and the full rebuild does not finish
   there (memory limit, measured 19 December). At 1x the work is CPU-bound
   (cores busy ≈ 1.0 on the big stages, ADR-004); at 3x memory is the first
   limit. The same job on a 16-CPU, 24–32 GB machine (`local[16]`, one setting)
   is the cheapest next step: four times the memory removes the failure, and
   four times the cores should bring the rebuild near 20 minutes. That last
   part is untested: the 3x events phase grew 4.9x, not 3x, so it must be
   measured on the candidate machine (point 4). A cluster becomes the answer only when one machine can no
   longer hold the shuffle on its local disk, or the month target is missed on
   the largest single machine available. The code does not change:
   `spark.master` moves from `local[4]` to a cluster URL.
4. Re-measure, do not re-estimate. The test this ADR left open, DuckDB over
   merged raw files, was run on 18 December (see "Flip points"): fast at 1x,
   out of memory at 3x with one configuration (4 GB limit, 4 threads). When volume
   reaches ~2x, run `python kk.py scale --replicas 2` and a real rebuild on the
   candidate machine before buying anything.

## Evidence

### Options tried

All were measured in the provided containers at their pinned limits.

| option | box | 1x result | evidence |
|---|---|---|---|
| A. The analyst's Pandas script (whole history in one process's memory) | laptop, 2 CPU / 2 GB | fails at 3 % of the history; survives 2 % (1.57 GiB peak); full history needs ~66 GiB | `evidence/baseline/pandas.jsonl` |
| B. DuckDB 1.4.1, single-process columnar engine with spill, same algorithm as the pipeline | laptop, 2 CPU / 2 GB | OOM-killed in 8–9 s (1.0 and 1.5 GB limits); with the earlier window dedupe it filled its 8 GB spill cap at 86 s | `evidence/baseline/single_machine.md` |
| B. same | Spark box, 4 CPU / 6 GB | on the raw files, does not finish: the process grows to the 6 GB limit whatever its `memory_limit` (5 GB, 3 GB), then pages (58 M major faults, ~35 % memory pressure) without progress; stopped at 854 s and ~360 s | same |
| B2. DuckDB on the raw files merged per arrival folder (9,233 -> 459 files, 129 s), duplicate step in two passes | laptop, 2 CPU / 2 GB | 2 % finishes in 18.3 s (0.97 GiB); the full history was not run | `evidence/baseline/single_machine.md` rows 10-11 |
| B2. same | Spark box, 4 CPU / 6 GB | **finishes**: 746.1 s and 773.9 s, 4.95 GiB peak, more than 8 GB spilled; Spark's exact counts and all 74 promotion figures. Core build only (no Iceberg, quality gate or month re-run). At 3x: out of DuckDB memory in the events write after 1,113 s | same, rows 12-17 |
| C. Spark 4.1, `local[4]`, one machine | Spark box, 4 CPU / 6 GB | this history: full rebuild median 1,118.1 s (18 min 38 s) over three quiet runs of the final code, 1,112.3-1,122.6 s (19 Dec; 1,138.6 s on 17 Dec), on a quiet host with the lab's 4 GB heap and Java's memory outside the heap bounded (earlier, unbounded: 1,314-1,777 s and runs killed by the container memory limit); month 140.4-158.5 s (2025-11) and 146.2-150.4 s (2026-03, the corrections month) on 19 Dec, job times without Spark start-up; earlier generation: 1,108 s (18 min 28 s), month 152–169 s (6 runs) | `evidence/runs/prod/`, `evidence/stages/full-2026-12-15.md`, `evidence/stages/tuned-full-v2.md`, `evidence/logs/clean_rebuilds_arena_2026-12-16.log` |

Option B got a fair configuration: keyed duplicate removal on narrow keys,
`preserve_insertion_order=false`, a spill directory, and threads equal to
CPUs. On 15 December it was also run on 2 %, 25 % and 50 % copies to find the
largest scale it survives. It survives none: it is killed at 2 % on the laptop
box and at 25 % and 50 % on the Spark box, each time within 25–35 s. Every copy
has the same ~9,230 files, so what fills the box is per-file reader state that
DuckDB does not count against its own limit, not the 108 M ids (at 2 % there
are only ~2 M). That is a weakness of this design on this file layout, and it
is not proof that every single-process engine fails. See "Flip points" below. Spark's per-task memory bound is what this data
needs: the key scan spilled 12.8 GB in memory and 1.1 GB to disk in bounded
pieces, and finished.

### At three times the volume

We measured tripled data without storing a 3x copy. `src/bench/scale.py` reads
the exports once and emits every row three times with distinct ids. Duplicates
stay duplicates inside each copy, and the counts check exactly: 323,917,986 rows
read, 1,289,787 duplicate ids = 3 x 429,929. Until 19 December a full 3x
rebuild had not been run (too little free disk on 12 December). This is what
we ran first:

| measured on the Spark box | 1x | 3x | ratio |
|---|---:|---:|---:|
| events phase, one month (2025-11: 7.2 M raw rows -> 4.66 M curated) | 71.5 s | 159.1 s | 2.23 |
| full-history key scan (108 M -> 324 M rows) | 418.0 s | 958.1 s | 2.29 |

Both scale below linearly, and from them we estimated 43–55 min for a 3x
rebuild and 4–8 min for a month. On 19 December both were run for real, on a
stored 3x copy (`src/bench/replicate_history.py`) with the final code
(runtime report §7, `evidence/scale/full_x3_2026-12-19/`):

| at 3x, 4 CPU / 6 GB, measured | result | target | verdict |
|---|---|---|---|
| full rebuild | events phase 3,937.8 s (4.9x its 1x time), then killed by the memory limit in `order_lines` | 20 min | missed: does not finish |
| one month (2025-11) | 310.2, 432.9, 318.7 s, 0 unexplained | 3 min | missed |

The month matched the estimate; the rebuild was worse than estimated, because
at 3x the events phase spills and the next phase runs out of memory. The
conclusion does not change, it gets firmer: at 3x this box is not enough, and
the next step is a single machine with more memory as well as more cores.

### Flip points: the volume at which each answer changes

Today's volume (1x): ~4,000 orders a day, 5.3 M order lines and 108 M
shopper events over two years. Expected in a year: ~3x.

| question | flip point | how it was found |
|---|---|---|
| Can one process hold it (the analyst's Pandas script, 2 GB box)? | between 2 % and 3 % of 1x (≈ 80–120 orders a day): survives 2 % at 1.57 GiB, killed at 3 % | measured ladder, `evidence/baseline/pandas.jsonl` |
| Can a single-process columnar engine do it (DuckDB on merged files)? | between 1x and 3x on the 6 GB box: the core build finishes at 1x (746-774 s) and runs out of memory at 3x (one configuration tried) | measured 18 December, `evidence/baseline/single_machine.md` rows 15-17 |
| Can it do it on the raw files (DuckDB, as first built)? | none found by volume: killed at 2 %, 25 %, 50 % and 100 %, within 25–35 s each time, because its memory grows with the ~9,230 files per query, not with rows | measured ladder, `evidence/baseline/single_machine.md` rows 6–9 |
| Does Spark on the 4-CPU / 6 GB box meet the full-rebuild target (20 min)? | ≈ 1x: 18 min 28 s on the earlier history, median 18 min 38 s (1,118.1 s, three quiet runs of the final code, 1,112.3-1,122.6 s, 19 Dec) on this one (runtime report §2, §5) | measured |
| Does it meet the month target (3 min)? | ≈ 1.1–1.3x (≈ 4,400–5,200 orders a day): 164 s at 1x (median), and the measured 3x month ratio puts every further 1x at +35 to +155 s | measured 1x and 3x month runs, interpolated |
| When is a cluster worth pricing? | beyond ≈ 4x (≈ 16,000 orders a day, ~430 M events over two years), or as soon as the rebuild's shuffle (~25 GB at 3x) no longer fits one machine's local disk | estimate: a 16-CPU single machine has ~4x today's cores, and the work scales with cores (ADR-004) |

Until 18 December the DuckDB rows were the weak point of this decision: on
the raw files DuckDB fails on file count, which says nothing about volume. This
ADR said that if DuckDB over merged files finished inside 20 minutes on the
6 GB box it should be superseded. Its core build did (875 s with the merge), so
the decision was re-examined rather than kept by default. It stands for two
reasons. First, at 3x DuckDB ran out of memory on the same box, and 3x is the
volume expected within a year. Second, the 875 s builds no Iceberg tables,
quality gate or month re-run, the parts that make the result publishable.
DuckDB at 3x was tried in one configuration only; a month-at-a-time DuckDB
build might fit, and is the test to run if the Spark box's cost ever matters.

## Alternatives rejected

* Fix the Pandas script (read only needed columns, categorical dtypes). This
  moves the failure point from 2–3 % to perhaps 10 %, never to 100 %, because
  the design keeps everything in one process's memory.
* DuckDB with a hashed 64-bit key to shrink the hash table. This would change
  the meaning of "same event" (hash collisions silently drop real events),
  which ADR-003 rules out.
* A managed cluster now. It costs money with no measured need, and it moves the
  data off the one machine the brief allows.

## Consequences

* The pipeline stays on Spark in `local` mode, and every number in this repo
  can be reproduced on one laptop-class machine.
* The monthly job is the daily operation, not the full rebuild. A full rebuild
  is a recovery tool ([runbook](../runbooks/recovery.md) §2). Missing the 20-minute target
  at 3x delays recovery, not the business. Missing the 3-minute month target at
  3x is the earlier and more important signal.
* Disk ran out first on the lab machine as set up on 12 December, before CPU
  or memory: the 3x run itself could not be stored then. The disk guard (12 GB free to start, cancel below
  5 GB) is what makes that safe.
* When the data grows or moves to object storage, the next step is a
  permanent "raw landed" table: each raw file loaded once on arrival into a
  compacted Iceberg table that rebuilds and month runs read instead of ~9,200
  small raw files. Its single-job form (keeping the checked rows on local disk
  between the key scan and the write) was measured here and rejected: 39 %
  slower on a fast local disk (runtime report §3d). The landed table pays where
  each read of the raw files is slow or billed, which this machine is not.
