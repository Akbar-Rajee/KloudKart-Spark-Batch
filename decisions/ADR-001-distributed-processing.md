# ADR-001: Use a distributed engine (Spark) on one machine today; at three times the volume, scale up to one larger machine before any cluster

- **Status:** Accepted (amended 2026-12-19)
- **Date:** 2026-12-12
- **Decision owner:** Akbar Rajee (data engineer)

## Context

Nana wants to know whether she must pay for a cluster, now or when volume
triples ([memo](../docs/client_memo.md)). Wrong one way, she pays for idle
machines; wrong the other way, the monthly figures stop arriving on time as
the business grows.

The brief sets two time targets on "the lab machine", one box with 4 CPU and
6 GB of memory for the job:

- a **full rebuild** (every table from two years of raw data) in under 20 minutes;
- a **one-month re-run** in under 3 minutes.

The data is two years of history: 107,933,783 raw clickstream events in
9,233 Parquet files (2.05 GB compressed) and 5,302,360 order lines. Some
measurements below were taken on an earlier generation of the same history;
the [runtime report](../docs/runtime_report.md), "Which history each
measurement used", says which.

"Distributed processing" covers two separate things, and we answer each
separately:

1. a **distributed engine** (Spark), which splits work into bounded tasks that
   spill to disk, so memory use does not grow with the data;
2. **distributed hardware**, meaning a cluster of machines.

The engine can run on one machine (`local[4]`: Spark with 4 worker threads in
one process).

### Machine, evidence and related records

- **Measured on:** Spark container 4 CPU / 6 GB (Spark 4.1.2, Iceberg 1.11.0); host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2).
- **Evidence:** [runtime report](../docs/runtime_report.md) §1, §2, §5, §6, §7; `evidence/baseline/`, `evidence/scale/`.
- **Related:** [ADR-003](ADR-003-duplicates-and-corrections.md) (the duplicate-removal method every engine below runs); [ADR-004](ADR-004-uneven-work.md) (uneven work across tasks).

## Decision

**Use a distributed engine today: Spark on one machine (`local[4]`), not a
cluster. At three times the volume, move the same code to one larger machine
first, and measure it there before buying anything.**

### The decision in detail

1. **A distributed engine: yes, today.** The analyst's Pandas script fails at
   3 % of the history, and DuckDB (a single-process engine that spills to
   disk) fails on the raw files. On merged files DuckDB builds the core
   tables at 1x, but not the rest of the pipeline (Alternative C). Spark on
   one machine meets both targets at 1x (today's volume), with little to
   spare:

   - **One month:** 140.4-158.5 s (2025-11) and 146.2-150.4 s (2026-03) with
     the final code on a quiet host, 19 December. Earlier code took a median
     of 164 s over 13 runs (144-206 s; the 4 runs over 180 s ran on a
     thermally throttled CPU, same work).
   - **Full rebuild:** median 1,118.1 s (18 min 38 s), three quiet runs of the
     final code on 19 December (1,112.3-1,122.6 s; 1,138.6 s on 17 December):
     77-88 s to spare, gone whenever other work shares the laptop's 4 cores.
   - **Memory** is also tight. With the lab's 4 GB Java heap, Java's memory
     outside the heap had to be bounded before full rebuilds stopped being
     killed (unbounded: 1,314-1,777 s and some runs killed; see runtime
     report §5, "Why two runs were killed"). That was settings, not a reason
     for a cluster.
2. **Distributed hardware: no, not today.** Nothing in the 1x evidence needs a
   second machine. The job finishes in bounded memory, and its limit is CPU
   (cores busy ≈ 1.0 on the big stages, ADR-004). A cluster bought now would
   pay for idle capacity, and one larger machine answers a CPU limit more
   cheaply than several.
3. **At 3x: the same code on a bigger single machine first.** On the
   4-CPU / 6 GB box at 3x both targets are missed, and the full rebuild does
   not finish: at 3x memory is the first limit. The cheapest next step is the
   same job on a 16-CPU, 24-32 GB machine (`local[16]`, one setting): four
   times the memory removes the failure, and four times the cores should bring
   the rebuild near 20 minutes. That last part is untested (the 3x events
   phase grew 4.9x, not 3x), so it must be measured there (point 4). A cluster
   becomes the answer only when one machine's local disk can no longer hold
   the shuffle, or the month target is missed on the largest single machine
   available; `spark.master` then moves to a cluster URL, with no code change.
4. **Re-measure, do not re-estimate.** When volume reaches ~2x, run
   `python kk.py scale --replicas 2` and a real rebuild on the candidate
   machine before buying anything.

### Evidence: options tried

All were measured in the provided containers at their pinned limits. The
run-by-run detail is in the [runtime report](../docs/runtime_report.md) §0,
§1 and §6, and in `evidence/baseline/single_machine.md`.

| option | box | 1x result | evidence |
|---|---|---|---|
| A. The analyst's Pandas script (whole history in one process's memory) | laptop, 2 CPU / 2 GB | fails at 3 % of the history; survives 2 % (1.57 GiB peak); full history needs ~66 GiB | `evidence/baseline/pandas.jsonl` |
| B. DuckDB 1.4.1 on the raw files, same algorithm, fair configuration | both boxes | never finishes: OOM-killed in 8–9 s on the laptop box; on the Spark box it grows to the 6 GB limit whatever its own memory limit and pages without progress (stopped at 854 s); killed at 2 %, 25 % and 50 % too | runtime report §6 |
| B2. DuckDB on the raw files merged per arrival folder (9,233 -> 459 files, 129 s) | Spark box, 4 CPU / 6 GB | **finishes**: 746.1 s and 773.9 s, 4.95 GiB peak, more than 8 GB spilled; Spark's exact counts and all 74 promotion figures. Core build only. At 3x: out of DuckDB memory after 1,113 s | runtime report §6 |
| C. Spark 4.1, `local[4]`, one machine | Spark box, 4 CPU / 6 GB | finishes: see point 1 above (earlier generation: 1,108 s and 152–169 s) | `evidence/runs/prod/`, `evidence/stages/tuned-full-v2.md`, `evidence/logs/clean_rebuilds_arena_2026-12-16.log` |

DuckDB on the raw files fails on the file count, not on volume: every scaled
copy has the same ~9,230 files, and per-file reader state fills the box within
25–35 s. Option B2 tests that layout question. Spark's per-task memory bound
is what this data needs: its key scan spilled 12.8 GB in memory and 1.1 GB to
disk in bounded pieces, and finished.

### Evidence: at three times the volume

A first estimate on 12 December, from parts of the job run at 3x without
storing a copy, gave 43–55 min for a rebuild and 4–8 min for a month
(runtime report §7). On 19 December both were run for real, on a stored 3x
copy (`src/bench/replicate_history.py`) with the final code
(`evidence/scale/full_x3_2026-12-19/`):

| at 3x, 4 CPU / 6 GB, measured | result | target | verdict |
|---|---|---|---|
| full rebuild | events phase 3,937.8 s (4.9x its 1x time), then killed by the memory limit in `order_lines` | 20 min | missed: does not finish |
| one month (2025-11) | 310.2, 432.9, 318.7 s, 0 unexplained | 3 min | missed |

The month matched the estimate; the rebuild was worse. Its shuffle grew
3.1x, but its spill from memory grew 7x and to disk 18x (runtime report §7),
and the next phase hit the memory limit (Docker `OOMKilled: true`). One
attempt, but it makes the conclusion firmer: the next machine needs more
memory as well as more cores.

### Evidence: flip points, the volume at which each answer changes

Today's volume (1x): ~4,000 orders a day, 5.3 M order lines and 108 M
shopper events over two years. Expected in a year: ~3x.

| question | flip point | how it was found |
|---|---|---|
| Can one process hold it (the analyst's Pandas script, 2 GB box)? | between 2 % and 3 % of 1x (≈ 80–120 orders a day) | measured ladder, `evidence/baseline/pandas.jsonl` |
| Can DuckDB do it? | raw files: none found by volume (killed at 2 % to 100 %, file count is the cause); merged files: between 1x and 3x on the 6 GB box (one configuration tried at 3x) | `evidence/baseline/single_machine.md` rows 6–9 and 15-17 |
| Does Spark on the 4-CPU / 6 GB box meet the full-rebuild target (20 min)? | ≈ 1x: 18 min 28 s on the earlier history, median 18 min 38 s on this one (runtime report §2, §5) | measured |
| Does it meet the month target (3 min)? | ≈ 1.2–1.3x (≈ 4,800–5,200 orders a day): 156.9 s at 1x (median, quiet host, 19 Dec), and the measured 3x month (median 318.7 s) adds about 81 s for each further 1x; on a hot host (164 s median) ≈ 1.2x | measured 1x and 3x month runs, interpolated |
| When is a cluster worth pricing? | beyond ≈ 4x (≈ 16,000 orders a day, ~430 M events over two years), or as soon as the rebuild's shuffle (~25 GB at 3x) no longer fits one machine's local disk | estimate: a 16-CPU, 24–32 GB machine has ~4x today's cores and memory; untested on such a machine |

### History

- **2026-12-15:** re-run on the regenerated history; the memory bounds were added after out-of-memory kills.
- **2026-12-18:** DuckDB on merged files tested. This record had said that if it finished inside 20 minutes on the 6 GB box, it should replace this decision. Its core build did (875 s with the merge), so the decision was re-examined rather than kept by default. It stands for the reasons in Alternative C.
- **2026-12-19:** figures updated to the final code; the 3x rebuild and month were run for real on a stored copy.

## Alternatives considered

### Alternative A: the analyst's Pandas script, made leaner

- **How it would work:** keep the single script, and read only the needed columns with categorical dtypes.
- **Why it is attractive:** it is the simplest thing to run, and the analyst already knows it.
- **Why rejected:** it still keeps everything in one process's memory, so it only delays the failure: perhaps from 3 % to 10 % of the history, never to 100 % (option A above).

### Alternative B: DuckDB over the raw files (including a hashed 64-bit key)

- **How it would work:** one single-process query over the ~9,230 raw files, spilling to disk. A hashed 64-bit key could shrink its hash table.
- **Why it is attractive:** one program, no cluster engine to run, and it spills to disk.
- **Why rejected:** it does not finish on either box at any scale tried (option B above). A hashed key would also let hash collisions silently drop real events, which ADR-003 rules out.

### Alternative C: DuckDB over raw files merged per arrival folder

- **How it would work:** merge the 9,233 raw files into 459 (129 s), then run the same method, with the duplicate step in two passes (option B2 above).
- **Why it is attractive:** it works today, and it is cheaper: the core tables of the whole history in 746.1 s and 773.9 s on the 6 GB box, with Spark's exact counts and promotion figures.
- **Why rejected:** it is only the core build. It writes no Iceberg tables, so there is no quality gate and no write-audit-publish (ADR-005), and it has no month re-run, the 3-minute target; each would have to be built and measured first. Spark also scales to a bigger box with no code change (`local[16]`), which is where both engines must go at 3x: on the 6 GB box both ran out of memory. If the Spark box's cost ever matters, a month-at-a-time DuckDB build is the test to run.

### Alternative D: a managed cluster now

- **How it would work:** run the same Spark code on several machines; `spark.master` moves to a cluster URL.
- **Why it is attractive:** room to grow without re-measuring.
- **Why rejected:** Nana would pay for capacity nothing needs yet, and the data would move off the one machine the brief allows.

## Consequences

- **What this buys:** no cluster bill, and every number in this repo can be reproduced on one laptop-class machine. Moving later needs no code change: `spark.master` moves from `local[4]` to a cluster URL.
- **What this costs:** little room to spare: 77-88 s on the full rebuild on a quiet host, and tight memory. On the lab machine as set up on 12 December, disk ran out first: the 3x copy could not be stored then. The disk guard (12 GB free to start, cancel below 5 GB) is what makes that safe.
- **What it costs the client if I am wrong:** slower recovery first, late monthly figures later. A full rebuild is a recovery tool ([runbook](../runbooks/recovery.md) §2), so missing 20 minutes delays recovery, not the business; the month target is the earlier and more important signal. If the untested larger machine misses the targets at 3x, a cluster must be priced sooner.
- **What would make me revisit this:** volume near ~2x (re-measure on the candidate machine, point 4); volume beyond ≈ 4x, or a rebuild shuffle that no longer fits one machine's local disk (price a cluster); the month target missed on the largest single machine available. When the data moves to object storage, the next step is a permanent "raw landed" table ([runtime report](../docs/runtime_report.md) §3d).

## What this survives

- **A single-machine challenger at every scale:** the Pandas and DuckDB ladders (`evidence/baseline/`). The decision was re-examined when DuckDB on merged files finished at 1x, and it held.
- **Three times the volume, run for real:** one 3x rebuild and three 3x month runs (`evidence/scale/full_x3_2026-12-19/`, `evidence/stages/x3-full-rebuild-killed-2026-12-19.md`). The answer got firmer.
- **Out-of-memory kills at 1x:** rebuilds killed on 15 and 16 December, none since the bounds (`evidence/logs/clean_rebuilds_arena_2026-12-16.log`, `postmortems/2026-12-15-rebuild-oom-kills.md`).
- **A busy or hot host:** slow rebuilds and month runs on a busy or throttled host are recorded, not hidden ([runtime report](../docs/runtime_report.md) §5).
