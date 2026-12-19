# Single-machine alternative: DuckDB 1.4.1, same algorithm as the Spark pipeline

`src/bench/duckdb_pipeline.py` does what the Spark build does (explicit casts per
source, keyed duplicate removal, first-arriving copy wins, curated Parquet out,
promotion figures), run by `python kk.py duckdb` under `src/bench/mem_probe.py`.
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
~2 M ids. The fair next test was DuckDB over the raw exports compacted into a
few hundred files first; it was run on 18 December (rows 10-17 below: the whole
history in 746-774 s, out of memory at 3x). On the raw layout, this evidence
says that this single-process design fails on the file count. It does not say that no single-process engine could do the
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
  in 18 min 28 s (1,108 s, `evidence/runs/prod/rebuild-20261212T084220Z-e5ed28.json`, `evidence/stages/tuned-full-v2.md`)
  because its memory is bounded per task and every shuffle and sort spills in
  bounded pieces (events phase: 28 GB spilled in memory, 2.7 GB to disk).

(*) Run 5's probe row is missing from the jsonl: stopping the run with
`pkill -f duckdb_pipeline.py` also matched the probe's own command line (it
carries the child's arguments), so the probe died before writing. Stop such runs
by PID. The figures for run 5 above were read directly from
`/sys/fs/cgroup/memory.stat` and `memory.pressure` at 10:04–10:07 UTC.

Not tried on 15 December, and why: a 3x run of DuckDB (it did not finish 1x);
hashing `event_id` to 64 bits to shrink the key (changes the semantics:
collisions would silently drop real events, which ADR-003 rules out).

## 18 December: DuckDB over the raw files merged per arrival folder

The test ADR-001 left open. `src/bench/compact_raw.py` (`python kk.py compact
DATASET`) merges the clickstream's files into one file per arrival folder and
contract, keeping each row's original path in `source_file`, so "the first copy
to arrive wins" decides exactly as before. Rows written are checked against
the footers, folder by folder. Order exports (25 files) are not merged. The
pipeline reads the merged files with `--compacted` (`python kk.py duckdb BOX 1
DATASET compacted`). Machine-readable rows: the last rows of
`single_machine.jsonl`; log `evidence/logs/duckdb_compacted_2026-12-18.log`;
merge records `compaction_history.json`, `compaction_dev.json`.

Host: the lab laptop (i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop),
quiet, no other container running. DuckDB 1.4.1.

**The merge:**

| data | files in -> out | rows in = out | size in -> out | time | peak (process / cgroup) |
|---|---|---|---|---|---|
| 2 % (dev) | 9,198 -> 457 | 2,156,838 | 81 MB -> 35 MB | 18.0 s | 1.44 / 1.70 GiB |
| 100 % (history) | 9,233 -> 459 | 107,933,783 | 2.05 GB -> 1.73 GB | 129.4 s | 1.98 / 5.73 GiB (the cgroup figure includes the file cache) |

**The build on merged files** (rows 10 onwards):

| # | box (limits) | data | memory_limit / threads | result | time | process peak |
|---|---|---|---|---|---|---|
| 10 | laptop (2 CPU / 2 GB) | 2 % merged | 1.5 GB / 2 | **finished**: 2,147,381 curated events, as Spark | 18.3 s | 0.97 GiB |
| 11 | laptop (2 CPU / 2 GB) | 2 % **raw** (control, same code) | 1.5 GB / 2 | killed for memory in the duplicate-key step, as on 15 December | < 1 min | (probe died with it) |
| 12 | Spark box (4 CPU / 6 GB) | 100 % merged, one-pass duplicate step | 5 GB / 4 | killed for memory in the duplicate-key step | 19.8 s | 5.90 GiB |
| 13 | Spark box (4 CPU / 6 GB) | same | 3 GB / 4 | killed the same way; afterwards the container had stopped and was restarted | < 1 min | (probe died with it) |
| 14 | Spark box (4 CPU / 6 GB) | 100 % merged, **two-pass** duplicate step, 8 GB spill cap | 4 GB / 4 | duplicate steps finished (27 s + 105 s); the events write then filled the 8 GB spill cap | 251.9 s | 4.44 GiB |
| 15 | Spark box (4 CPU / 6 GB) | same, 40 GB spill cap | 4 GB / 4 | **finished**: 107,405,412 events, 5,081,952 order lines | **746.1 s** | 4.95 GiB |
| 16 | Spark box (4 CPU / 6 GB) | same (repeat) | 4 GB / 4 | **finished**, same counts | **773.9 s** | 4.87 GiB |
| 17 | Spark box (4 CPU / 6 GB) | **3x** merged (each file read three times, ids made distinct per copy), 120 GB spill cap | 4 GB / 4 | duplicate steps finished (150 s + 345 s); the events write then failed: DuckDB could not hold a block in its 4 GB ("failed to pin block") | 1,113.1 s | 4.89 GiB |

**What changed between row 12 and row 14.** The duplicate step kept, for every
one of the 108 M ids, the smallest "arrival folder | file path" string (about
100 bytes), although only 528,371 ids have copies. It now runs in two passes, as
Spark's key scan does: ids and counts first, then the first-arrival key for the
duplicated ids only. Same rule, same result.

**Same answer as Spark.** Both runs give Spark's published counts exactly, and
all 74 promotions match Spark's `marts.promo_performance` on views, orders, net
and retail revenue, baseline days and the three baseline averages
(`src/bench/compare_promo.py`: `"identical": true`).

**What it means.** The 15 December failures were the file layout and one
wasteful step, not volume. On merged files, one DuckDB process builds the
curated tables and the promotion figures for the whole history in 746-774 s,
plus 129 s for the merge if it is done from scratch (in production each folder
is merged once, when it is complete). Spark's whole rebuild takes a median of
1,118.1 s (19 December; 1,138.6 s on 17 December).

It is not yet a like-for-like replacement. The DuckDB build has no Iceberg
tables, so no write-audit-publish, tags or time travel; no quality gate, quarantine
table or Finance outcome table; and no one-month re-run, which is the daily
operation. It also needed more than 8 GB of spill on disk, and at 3x volume it
did not finish on the same box (row 17), where Spark's measured 3x phases did
(runtime report §7). Still open: the 2 GB laptop on the full history.
