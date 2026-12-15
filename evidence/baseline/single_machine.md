# Single-machine alternative: DuckDB 1.4.1, same algorithm as the Spark pipeline

`bench/duckdb_pipeline.py` does what the Spark build does (explicit casts per
source, keyed duplicate removal, first-arriving copy wins, curated Parquet out,
promotion figures), run by `bench/single_machine.sh` under `bench/mem_probe.py`.
Machine-readable rows: `single_machine.jsonl`. Logs: `evidence/logs/duckdb_*.log`.

| # | box (limits) | DuckDB memory_limit / threads | dedupe | result | time | evidence |
|---|---|---|---|---|---|---|
| 1 | laptop (2 CPU / 2 GB) | 1 GB / 2 | window (ROW_NUMBER over full rows) | failed: spill cap reached (`Out of Memory Error: failed to offload data block of size 256.0 KiB (7.4 GiB/7.4 GiB used)`) | 86 s | jsonl row 1 (its log was overwritten by run 3) |
| 2 | laptop (2 CPU / 2 GB) | 1.5 GB / 2 | keyed (narrow GROUP BY event_id) | OOM-killed by the kernel (exit 137) | 8.1 s | jsonl row 2, `duckdb_laptop_1x.log` |
| 3 | laptop (2 CPU / 2 GB) | 1 GB / 2 | keyed | OOM-killed by the kernel (exit 137) | 9.3 s | jsonl row 3, `duckdb_laptop_1x_1gb.log` |
| 4 | Spark box (4 CPU / 6 GB) | 5 GB / 4 | keyed | did not finish: stuck in the duplicate-key step; stopped at 854 s (exit 143) | 854 s | jsonl row 4, `duckdb_spark_1x.log` |
| 5 | Spark box (4 CPU / 6 GB) | 3 GB / 4 | keyed | did not finish: same step, same symptom; stopped at ~6 min | ~360 s | `duckdb_spark_1x_3GB.log`, observations below (*) |

Scale ladder, 15 December (`evidence/logs/duckdb_ladder_2026-12-15.log`, last three
rows of `single_machine.jsonl`), to find the largest scale DuckDB survives:

| # | box (limits) | data | memory_limit / threads | result | time | peak |
|---|---|---|---|---|---|---|
| 6 | laptop (2 CPU / 2 GB) | 25 % copy (0.60 GB, 9,227 files) | 1.5 GB / 2 | exit 137 after the views were set up; the memory probe died with it, so this run has no jsonl row and its OOM is not corroborated by the cgroup (rows 7–9 are) | < 1 min | not recorded |
| 7 | laptop (2 CPU / 2 GB) | 2 % copy (dev, 113 MB) | 1.5 GB / 2 | OOM-killed in the duplicate-key step | 27.6 s | 2.00 GiB (RSS 2.03 GiB) |
| 8 | Spark box (4 CPU / 6 GB) | 25 % copy | 5 GB / 4 | OOM-killed in the duplicate-key step | 35.6 s | 6.00 GiB (RSS 5.88 GiB) |
| 9 | Spark box (4 CPU / 6 GB) | 50 % copy (1.14 GB, 9,236 files) | 5 GB / 4 | OOM-killed before the duplicate-key step finished | 23.3 s | 6.00 GiB (RSS 5.87 GiB) |

**What the ladder shows:** DuckDB, as run here, survives no scale at all, not
even 2 %. The failure does not scale with volume. At 2 % and at 50 % the
process reaches the box's limit within 25–35 s, and every copy has the same
~9,230 files, because the generator keeps the file layout and scales the rows.
So the memory DuckDB does not account to `memory_limit` grows with the
number of files opened in one query (`read_parquet` over ~9,230 files with
`filename=true`), not with the number of rows. That corrects the earlier
reading below, which blamed the hash table of 108 M ids: at 2 % there are only
~2 M ids. The fair next test, not run, is DuckDB over the raw exports
compacted into a few hundred files first, or fed one month of files at a time.
Until that runs, this evidence says that this single-process design fails on
this file layout. It does not say that no single-process engine could do the
job.

What runs 4 and 5 showed, read from the container's cgroup while they ran:

* The DuckDB process grew to 6.2 GB resident (the box's whole limit) within the
  first ~15 s, **whatever `memory_limit` said** (5 GB or 3 GB): the excess is
  memory DuckDB does not account to its buffer manager (Parquet readers over
  9,226 input files with `filename=true`, string heap of 108 M distinct ids).
* Once at the limit the kernel pages the process's own memory in and out:
  58 M major page faults in run 4; ~68,000 major faults per second and memory
  pressure (`memory.pressure`, `full avg60`) of ~35 % in run 5. DuckDB's own
  spill file stopped growing after the first minute in both runs (1.7 GB and
  2.5 GB): no forward progress, only paging.
* Spark on the same box, same data, same algorithm finished the whole rebuild
  in 18 min 41 s (`evidence/runs/prod/`, `evidence/stages/tuned-full-v2.md`)
  because its memory is bounded per task and every shuffle and sort spills in
  bounded pieces (events phase: 28 GB spilled in memory, 2.7 GB to disk).

(*) Run 5's probe row is missing from the jsonl: stopping the run with
`pkill -f duckdb_pipeline.py` also matched the probe's own command line (it
carries the child's arguments), so the probe died before writing. Stop such runs
by PID. The figures for run 5 above were read directly from
`/sys/fs/cgroup/memory.stat` and `memory.pressure` at 10:04–10:07 UTC.

Not tried, and why: a 3x run of DuckDB (it does not finish 1x); hashing
`event_id` to 64 bits to shrink the key (changes the semantics: collisions would
silently drop real events, which ADR-003 rules out).
