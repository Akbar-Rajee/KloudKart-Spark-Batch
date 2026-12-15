# ADR-001: Is distributed processing justified, today and at three times the volume?

* Status: accepted
* Date: 2026-12-12 (revised 2026-12-15 after re-running the pipeline on the regenerated history)
* Deciders: data engineer (author), answering Nana's budget question ([memo](../docs/memo.md))
* Related: [runtime report](../docs/runtime_report.md) §1, §2, §6, §7; `evidence/baseline/`, `evidence/scale/`;
  [ADR-003](ADR-003-duplicates-and-corrections.md) (the dedupe algorithm every engine below runs);
  [ADR-004](ADR-004-uneven-work.md) (skew)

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

## Options tried

All were measured in the provided containers at their pinned limits.

| option | box | 1x result | evidence |
|---|---|---|---|
| A. The analyst's Pandas script (whole history in one process's memory) | laptop, 2 CPU / 2 GB | fails at 3 % of the history; survives 2 % (1.57 GiB peak); full history needs ~66 GiB | `evidence/baseline/pandas.jsonl` |
| B. DuckDB 1.4.1, single-process columnar engine with spill, same algorithm as the pipeline | laptop, 2 CPU / 2 GB | OOM-killed in 8–9 s (1.0 and 1.5 GB limits); with the earlier window dedupe it filled its 8 GB spill cap at 86 s | `evidence/baseline/single_machine.md` |
| B. same | Spark box, 4 CPU / 6 GB | does not finish: the process grows to the 6 GB limit whatever its `memory_limit` (5 GB, 3 GB), then pages (58 M major faults, ~35 % memory pressure) without progress; stopped at 854 s and ~360 s | same |
| C. Spark 4.1, `local[4]`, one machine | Spark box, 4 CPU / 6 GB | this history: full rebuild 1,244 s (20 min 44 s) with a 3.5 GB heap; with a 4 GB heap 1,314-1,777 s and 2 of 5 runs killed when the container ran out of memory outside the Java heap; month 169 s; earlier generation: 1,108 s (18 min 28 s), month 152–169 s (6 runs) | `evidence/runs/prod/`, `evidence/stages/full-2026-12-15.md`, `evidence/stages/tuned-full-v2.md` |

Option B got two chances and a fair configuration: keyed duplicate removal on
narrow keys, `preserve_insertion_order=false`, a spill directory, and threads
equal to CPUs. It fails for the same reason as Pandas, one level down. One
process must hold a hash table of 108 M distinct string ids plus readers for
9,226 files, and the parts of that it does not count against its own limit are
enough to exceed the box. Spark's per-task memory bound is what this data
needs: the key scan spilled 12.8 GB in memory and 1.1 GB to disk in bounded
pieces, and finished.

## At three times the volume

We measured tripled data without storing a 3x copy. `src/bench/scale.py` reads
the exports once and emits every row three times with distinct ids. Duplicates
stay duplicates inside each copy, and the counts check exactly: 323,917,986 rows
read, 1,289,787 duplicate ids = 3 x 429,929. A full 3x rebuild could not be run
end to end: it needs ~25 GB of free disk for shuffle and output, and the lab
machine has 15–17 GB. This is what we ran:

| measured on the Spark box | 1x | 3x | ratio |
|---|---:|---:|---:|
| events phase, one month (2025-11: 7.2 M raw rows -> 4.66 M curated) | 71.5 s | 159.1 s | 2.23 |
| full-history key scan (108 M -> 324 M rows) | 418.0 s | 958.1 s | 2.29 |

Both scale below linearly (fixed costs: file listing, planning, session), and
neither ran out of memory. Applying those ratios (2.2–3.0, phase by phase) to
the measured 1x runs gives:

| at 3x, one machine | estimate | target | verdict |
|---|---:|---:|---|
| full rebuild | 48–62 min (1,244 s x 2.3–3.0) | 20 min | missed |
| one month | 4–8 min (169 s: events 56 s x 2.2, the other 113 s x 1–3) | 3 min | missed |

These are estimates from measured scaling, not a measured 3x rebuild. The
runtime report says so wherever it uses them.

## Decision

1. A distributed engine: yes, today. Neither single-process option finishes
   the history on the lab machine, and the cause (memory that grows with
   distinct keys) gets worse with volume. Spark on one machine finishes and
   meets the month target at 1x (11 s to spare). The full rebuild is marginal:
   18 min 28 s on the earlier generation, 20 min 44 s on this history, so the
   20-minute target is missed today by 44 s. At 6 GB the box is also tight on
   memory: with a 4 GB heap, Java's heap plus its native memory plus the Python
   driver reached the limit and 2 of 5 runs were killed. A 3.5 GB heap left
   ~0.7 GB of headroom and fixed it (runtime report §5). That was a setting,
   not a reason for a cluster.
2. Distributed hardware: no, not today. Nothing in the 1x evidence needs a
   second machine: the job finishes in bounded memory and is CPU-bound. A
   cluster bought now would be paying for idle capacity. The miss on the full
   rebuild is a CPU and memory-headroom question on a 4-core, 6 GB box, which
   one larger machine answers more cheaply than several.
3. At 3x: the same code on a bigger single machine first. Both targets are
   missed on a 4-CPU box at 3x, but the work is CPU-bound (cores busy ≈ 1.0 on
   the big stages, ADR-004) and scales with cores. The same job on a 16-CPU,
   24–32 GB machine (`local[16]`, one setting) is the cheapest next step and
   should bring a 3x full rebuild back under 20 minutes (~4x the cores for
   ~2.3–3x the work). A cluster becomes the answer only when one machine can no
   longer hold the shuffle on its local disk, or the month target is missed on
   the largest single machine available. The code does not change:
   `spark.master` moves from `local[4]` to a cluster URL.
4. Re-measure, do not re-estimate. When volume reaches ~2x, run
   `python kk.py scale --replicas 2` and a real rebuild on the candidate machine
   before buying anything.

## Consequences

* The pipeline stays on Spark in `local` mode, and every number in this repo
  can be reproduced on one laptop-class machine.
* The monthly job is the daily operation, not the full rebuild. A full rebuild
  is a recovery tool ([runbook](../runbooks/recovery.md) §2). Missing the 20-minute target
  at 3x delays recovery, not the business. Missing the 3-minute month target at
  3x is the earlier and more important signal.
* Disk runs out first on the lab machine, before CPU or memory: the 3x run
  itself could not be stored. The disk guard (12 GB free to start, cancel below
  5 GB) is what makes that safe.

## Alternatives rejected

* Fix the Pandas script (read only needed columns, categorical dtypes). This
  moves the failure point from 2–3 % to perhaps 10 %, never to 100 %, because
  the design keeps everything in one process's memory.
* DuckDB with a hashed 64-bit key to shrink the hash table. This would change
  the meaning of "same event" (hash collisions silently drop real events),
  which ADR-003 rules out.
* A managed cluster now. It costs money with no measured need, and it moves the
  data off the one machine the brief allows.
