# Runtime report

Kloud Kart history: full rebuild and one-month reprocess.

Every number below was taken inside the provided containers with their pinned
limits (Spark: 4 CPU / 6 GB; laptop: 2 CPU / 2 GB) and read back from files under
`evidence/` that the run itself wrote. No limit was raised for any measurement.
This report follows the shared measurement template: Target, Method, Results,
Before / after, Caveats. The detailed sections keep their numbers (§0 to §8) so
that links from other documents still work: §0, §1, §2, §5, §6 and §7 are under
Results; §3, §4 and §8 are under Before / after. Each section gives the command
that reproduces it and the evidence file.

## Target

From the brief, measured on the lab machine inside the pinned limits:

* **Full rebuild** of the curated history: under **20 minutes**.
* **One month** reprocessed, without touching other months: under **3 minutes**.
* A measured answer on whether distributed processing is needed at today's
  volume and at **three times** today's volume, against a single-machine
  alternative actually run, with the Pandas baseline's peak memory and the
  largest scale it survives.

## Method

- **Hardware / container spec:** Spark container 4 CPU / 6 GB (Spark 4.1.2
  `local[4]`, Iceberg 1.11.0, 4 GB driver heap with Java's memory outside the
  heap bounded, §5); "laptop" container 2 CPU / 2 GB for the Pandas baseline
  and DuckDB on the small box. Host: i7-10510U 4C/8T, 31 GB, Windows 11 +
  Docker Desktop (WSL2). The 4-CPU limit caps how many cores Spark uses, not
  how fast they are (§5).
- **What was timed, from which event to which event:** full rebuild and month
  runs: job time, the sum of the run's own steps from the first step to the
  publish, as written in the run record (`evidence/runs/prod/`); run records add
  3-4 s of Spark start-up and shutdown, and a `verify-month` run also its
  comparison with the published tables. Phase and stage times come from the
  run record and the history server (`evidence/stages/`). Pandas and DuckDB:
  wall time of the process under the memory probe (`src/bench/mem_probe.py`),
  with the cgroup peak memory. Layout queries: the query alone, with bytes and
  files from Iceberg's scan metrics.
- **Runs, warm or cold, and which figure is reported:** each pipeline run is a
  new Spark application. Final timings are three runs on a quiet host, with the
  host's CPU load logged beside them; the median is reported with the range.
  Layout queries ran once to warm up and three times measured (median). Runs
  on a busy host are reported, marked as such, never dropped.
- **How to reproduce:** `python kk.py rebuild` (full rebuild), `python kk.py
  month 2025-11` and `python kk.py verify-month 2025-11` (one month),
  `python kk.py baseline` (Pandas), `python kk.py duckdb BOX 1 DATASET`
  (DuckDB), `python kk.py tuning`, `python kk.py layout`, `python kk.py scale
  --replicas 3 --scope 2025-11`, `python kk.py maintain`,
  `python kk.py stage-report`. Each section below names its own command and
  evidence.

### Which history each measurement used

The history was regenerated for cohort `Cohort-1` and the pipeline re-run on it
on 15 December 2026. The data diagnosis, the promotion figures, the full
rebuild with its stage breakdown, the one-month reprocess and the month
check (sections 2 and 5) were measured on this history, and so were §3c
(15 December), §3d (16-17 December), the scale ladder and merged-file runs of
§6 (15 and 18 December) and maintenance run 3 of §8 (16 December). The other
benchmark sections (1, 3a-3b, 4, 7, and maintenance runs 1-2 of §8) were
measured on 12 December 2026 on an earlier generation of the history of the
same size and shape (107,972,662 raw events in 9,226 files, against
107,933,783 in 9,233 now; 5,301,916 order lines against 5,302,360) and have not
been re-run. They compare engines, settings and layouts on the same input, so
their conclusions carry over, but their absolute numbers are from that
generation. Each can be re-run on this history with the command in its
section.

In ADR-001's table of options, the analyst's Pandas script (A), DuckDB on the
raw files (B) and the 3x part-runs were measured on 12 December on the earlier
generation (107,972,662 events in 9,226 files); Spark on one machine (C) was
measured on both generations; DuckDB on merged files (B2) and the stored 3x
copy were measured on this history.

## Results

All on the Spark box (4 CPU / 6 GB) unless the row says the laptop box
(2 CPU / 2 GB). Times are job times (Method). p95 needs more runs than three,
so it is given only where enough runs exist.

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---:|---:|---:|---:|---|
| Full rebuild, 1x, final code, quiet host (19 Dec), Spark 4 CPU / 6 GB | 3 | 1,118.1 s (18 min 38 s) | n/a (3 runs) | 1,122.6 s | Yes, 77-88 s to spare |
| Full rebuild, 1x, quiet host (17 Dec), Spark 4 CPU / 6 GB | 3 | 1,138.6 s | n/a (3 runs) | 1,172.4 s | Yes |
| Full rebuild, 1x, busy host (video call, virus scan; 16 Dec), Spark 4 CPU / 6 GB | 4 | n/a (settings differ per run) | n/a | 1,614 s | No (1,322-1,614 s) |
| One month 2025-11, 1x, final code, quiet host (19 Dec), Spark 4 CPU / 6 GB | 3 | 156.9 s | n/a (3 runs) | 158.5 s | Yes, 21-40 s to spare |
| One month 2026-03 (all Finance corrections), 1x, final code (19 Dec), Spark 4 CPU / 6 GB | 3 | 149.3 s | n/a (3 runs) | 150.4 s | Yes |
| One month 2025-11, 1x, earlier code, last 4 runs on a hot host, Spark 4 CPU / 6 GB | 13 | 164 s | not computed | 206 s | Partly: 9 of 13 under 180 s |
| One month = full rebuild for that month (2025-11, 2026-03), Spark 4 CPU / 6 GB | | | | | Yes: identical row for row |
| Pandas script, 1x, laptop 2 CPU / 2 GB | 1 | n/a | n/a | OOM-killed at 23.1 s | No: survives 2 % (1.57 GiB peak), killed at 3 % |
| DuckDB on merged files, 1x, core build only, Spark 4 CPU / 6 GB (18 Dec) | 2 | n/a (746.1 s, 773.9 s) | n/a | 773.9 s (+129.4 s merge) | Partly: no Iceberg tables, quality gate or month re-run |
| Full rebuild, 3x, stored copy, final code (19 Dec), Spark 4 CPU / 6 GB | 1 | n/a | n/a | killed after a 3,937.8 s events phase | No: does not finish (memory limit) |
| One month 2025-11, 3x, final code (19 Dec), Spark 4 CPU / 6 GB | 3 | 318.7 s | n/a (3 runs) | 432.9 s | No |

### Headline

**Headline.** On the lab laptop, inside the pinned limits:

* **Full rebuild: median 1,118.1 s (18 min 38 s)** over three quiet runs of the final
  code on 19 December (1,112.3 / 1,118.1 / 1,122.6 s): under the 20-minute target every
  time, by 77-88 s. On 17 December, before the second review: median 1,138.6 s
  (1,108.9-1,172.4 s). A busy laptop (video call, virus scan) adds 3-8 minutes: 22-27 min in all (§5).
* **One month: 140.4-158.5 s** (job time, 19 December, §5) for both months measured,
  under 3 minutes by 21-40 s on a quiet machine, and row-for-row identical to the full rebuild.
  On a hot machine (after hours of back-to-back runs) a month can go over: 4 of 13
  earlier runs of 2025-11 did (144-206 s, §5), so the month target has no margin then.
* **Limits:** Pandas fails on the 2 GB laptop at 3 % of the history; at 3x
  the volume this box misses both targets, measured (§7): the full rebuild does
  not finish (memory limit), and a month takes 310-433 s.

| § | Measurement | Verdict |
|---|---|---|
| 1 | Pandas script on the 2 GB laptop | fails at 3 % of the history; survives 2 % at 1.57 GiB |
| 2 | The full rebuild in Spark, with stage evidence | median 1,118.1 s (18 min 38 s, three quiet runs of the final code, 1,112.3-1,122.6 s, 19 Dec; 1,138.6 s on 17 Dec) on this history with the lab's 4 GB heap and Java's memory outside the heap bounded, all rows reconciled; before the bounds, full rebuilds at 4 GB were killed for memory on 15 and 16 December (§5) |
| 3 | Tuning: partitions, shuffle, adaptive execution, dedupe, write distribution | 330 -> 220 s on a 10 % sample; 29.4 -> 18.5 min full (earlier generation) |
| 4 | File layout: partitioning, file size, compression, sort | monthly, zstd, ~60 MB files, unsorted |
| 5 | The targets: 20 min full, 3 min one month | month met: final code on a quiet host 140.4-158.5 s (19 Dec, 2025-11 and 2026-03); earlier, 164 s median over 13 runs (144–206 s, 4 over, on a hot host); full met: median 1,118.1 s (18 min 38 s) on a quiet host, 77-88 s to spare (19 Dec; 1,138.6 s on 17 Dec); over 20 min when the host is busy (§5); 18 min 28 s on the earlier generation |
| 6 | Single-machine alternative (DuckDB) | on the raw files: does not finish at any scale (file count, not volume). On the files merged per arrival folder: **finishes the whole history in 746-774 s** on the Spark box (+129 s for the merge), with Spark's exact counts and promotion figures, but without Iceberg, the quality gate or a month re-run |
| 7 | Three times the volume | both targets missed on this box, measured 19 Dec: the rebuild was killed by the memory limit after a 65.6-min events phase; a month took 310-433 s |
| 8 | Table maintenance: compaction, expiry, orphans | measured three times; run 3 (16 Dec): all tables 17.57 -> 2.28 GB on disk, 64 -> 1 files for corrections. The events table at 29.3 GB on 18 Dec (all tables ~31.7 GB) after more rebuilds, each kept 7 days for rollback (§8) |

### 0. Measurement log

One row per measured configuration, in the register's measurement-log fields.
"1x" = today's history (108 M events, 5.3 M order lines, 2.05 GB of exports).

| Data volume | Engine | CPU limit | Memory limit | Duration | Peak memory | Result / notes |
|---|---|---:|---:|---:|---:|---|
| 1 % | Pandas (analyst script) | 2 | 2 GB | 30.1 s | 0.91 GiB | completed |
| 2 % | Pandas | 2 | 2 GB | 34.6 s | 1.57 GiB | completed: **largest scale Pandas survives** |
| 3 % | Pandas | 2 | 2 GB | 35.6 s | 2.00 GiB | OOM-killed (exit 137 + cgroup `oom_kill`) |
| 5 %, 10 %, 1x | Pandas | 2 | 2 GB | 23–34 s | 2.00 GiB | OOM-killed |
| 2 % | DuckDB 1.4.1 | 2 | 2 GB | 27.6 s | 2.00 GiB | OOM-killed |
| 25 %, 50 % | DuckDB | 4 | 6 GB | 23–36 s | 6.00 GiB | OOM-killed |
| 1x | DuckDB | 2 | 2 GB | 8–9 s | 2.00 GiB | OOM-killed |
| 1x | DuckDB | 4 | 6 GB | 854 s | 6.00 GiB | no progress (paging); stopped |
| 2 %, raw files merged per arrival folder (18 Dec) | DuckDB, two-pass duplicate step | 2 | 2 GB | 18.3 s | 0.97 GiB | completed (§6) |
| 1x, merge of the raw files (18 Dec) | DuckDB | 4 | 6 GB | 129.4 s | 1.98 GiB | completed; 9,233 -> 459 files, rows equal |
| 1x, merged files (18 Dec) | DuckDB, two-pass duplicate step, 4 GB limit, 40 GB spill cap | 4 | 6 GB | 746.1 s, 773.9 s | 4.95 GiB | completed; Spark's exact counts and promotion figures; core build only (§6) |
| 3x, merged files (18 Dec) | DuckDB, as above, 120 GB spill cap | 4 | 6 GB | 1,113.1 s | 4.89 GiB | failed in the events write (out of DuckDB memory) after both duplicate steps |
| 1x full rebuild | Spark 4.1.2 `local[4]`, 4 GB heap, nothing capped | 4 | 6 GB | 1,314–1,777 s | 6.00 GiB | 3 succeeded, 2 OOM-killed (memory outside the heap) |
| 1x full rebuild (17 Dec, final) | Spark, 4 GB heap, memory outside the heap bounded, narrow key scan, one-pass quality gate, 32 MB post-shuffle partitions | 4 | 6 GB | **1,108.9-1,172.4 s, median 1,138.6 s** (3 runs, quiet host) | 5.48 GiB on 16 Dec (528 MB headroom) | succeeded, 0 kills, guard on (§5) |
| 1x full rebuild (19 Dec, after the second review) | Spark, as above, plus bounded correction MERGE, semi-join, one-pass month comparison | 4 | 6 GB | **1,112.3-1,122.6 s, median 1,118.1 s** (3 runs, quiet host, CPU load 7 % before the first) | not logged | all succeeded; reconciled, 0 unexplained |
| 1x one month (2025-11) | Spark | 4 | 6 GB | 144–206 s, median 164 s (13 runs) | – | all succeeded; identical to the full rebuild; slow runs = throttled CPU (§5) |
| 3x, one month (events phase) | Spark | 4 | 6 GB | 159.1 s (1x: 71.5 s) | – | succeeded (§7; earlier generation) |
| 3x, full key scan | Spark | 4 | 6 GB | 958.1 s (1x: 418.0 s) | – | succeeded (§7; earlier generation) |
| 3x full rebuild, stored 3x copy (19 Dec) | Spark, final code | 4 | 6 GB | events phase 3,937.8 s (1x: 780.7-808.8 s) | 6 GB (limit) | **killed by the memory limit** in `order_lines`, exit 137, `OOMKilled=true` (§7) |
| 3x one month 2025-11, stored 3x copy (19 Dec) | Spark, final code | 4 | 6 GB | 310.2, 432.9, 318.7 s (1x: 140.4-158.5 s) | – | all succeeded, 0 unexplained (§7) |

### 1. The analyst's Pandas script on the laptop

| | |
|---|---|
| What ran | the analyst's script, unmodified (`resources/starter-bundle/analyst_promo_report.py`, identical to the one supplied) |
| Where | compose service `pandas` (profile `baseline`): 2 CPU, 2 GB, no swap inside the limit |
| Data | the same cohort (`Cohort-1`) generated at 1 %, 2 % (`dev`), 3 %, 5 %, 10 % and 100 % (`python kk.py generate 0.01 0.03 0.05 0.1` for the partial copies, `generate dev` for 2 %, `generate` for the full history) |
| Probe | `src/bench/mem_probe.py`: kernel cgroup peak (`memory.peak`), cgroup memory sampled every 0.75 s, peak RSS of the child, OOM-kill flag |
| Command | `python kk.py baseline` |
| Evidence | `evidence/baseline/pandas.jsonl`, `evidence/logs/pandas_baseline.log`, `evidence/baseline/report_*.csv` |

| scale | events | order lines | result | wall s | peak memory (cgroup) | peak RSS |
|---|---:|---:|---|---:|---:|---:|
| 1 % | 1,078,526 | 53,272 | finished, 74 promotions | 30.1 | 0.91 GiB | 0.84 GiB |
| 2 % (`dev`) | 2,161,783 | 106,135 | finished, 74 promotions | 34.6 | 1.57 GiB | 1.48 GiB |
| 3 % | ~3.2 M | ~159 k | killed by the kernel (OOM, exit 137) | 35.6 | 2.00 GiB (limit) | 1.94 GiB |
| 5 % | ~5.4 M | ~265 k | OOM-killed | 34.3 | 2.00 GiB | 2.03 GiB |
| 10 % | ~10.8 M | ~530 k | OOM-killed | 29.1 | 2.00 GiB | 2.03 GiB |
| 100 % | 107,972,662 | 5,301,916 | OOM-killed while still reading files | 23.1 | 2.00 GiB | 2.02 GiB |

The largest scale it survives is 2 % of the history (2.16 M events). At 3 % it is
killed. The probe's memory timeline shows where and why.

Where it dies. For 1-10 % the first ~22 s read 9,198 files one by one into a
Python list of DataFrames, and memory climbs slowly from 0.12 to 0.27 GiB. Then
`pd.concat` builds one frame from them while the list is still alive, and the
`merge` with the catalogue makes a second full copy with one more column. Memory
jumps from 0.3 to 1.7 GiB in ten seconds and the kernel kills the process at the
2 GiB line. At full scale it never gets that far: the list of 9,226 per-file
frames alone passes 2 GiB at 23 s.

Why. The script holds every event, every column, in memory at once, and at the
peaks it holds it two or three times over (list, concatenated frame, merged
frame). String ids (`event_id`, `session_id`, `order_id`) are Python objects of
~60-80 bytes each, against the 8-16 bytes they take in Parquet. The peak cost is
~610 MiB per million events (the slope between the 1 % and 2 % runs), so the
full history would need about 66 GiB of memory to finish: 33x what the laptop
has. A bigger laptop does not fix this.

What it means for the decision. Rewriting the script to read only the needed
columns would move the line (maybe to 10 %), not remove it. Any design that
materialises the whole history in one process's memory fails. We need a design
that streams through the data in bounded memory. Section 2 (one machine,
distributed engine) and section 6 (one machine, single-process columnar engine)
are the two candidates we measured.

### 2. The same job in Spark, with stage evidence

| | |
|---|---|
| What ran | `python kk.py rebuild` (`src/kloudkart/jobs/build.py`): every source read with its explicit schema, validated, de-duplicated, corrected, reconciled, marts built, published |
| Where | `kloudkart-spark-1`: Spark 4.1.2 `local[4]`, 4 CPU / 6 GB, profile `tuned` (`src/kloudkart/session.py`), heap 4 GB with native memory capped (§5) |
| Run | `rebuild-20261216T151149Z-3fa96e`, app `local-1797433897775`, 2026-12-16 15:11, on this history, final settings, quiet host |
| Evidence | `evidence/runs/prod/rebuild-20261216T151149Z-3fa96e.json` (phases, facts), `evidence/stages/full-2026-12-16-final.{md,json}` (history-server REST API: every stage's tasks, shuffle, spill), `evidence/logs/clean_rebuilds_arena_2026-12-16.log` |

| phase | s | what dominates (stage evidence) |
|---|---:|---|
| events | 790 | 108 M rows: the narrow duplicate-key scan (237 s, 0.53 GB shuffle, 0.17 GB spilled; before the rewrite 1.64 GB shuffle and 1.15 GB spilled), the full decode and sort-shuffle (238 s, 4.5 GB shuffle written, no spill), then the curated write (248 s, 4.5 GB read, 1.76 GB of Parquet out) |
| order_lines | 121 | 5.3 M lines decoded, deduplicated and written |
| finance_corrections | 24 | MERGE of 1,852 corrections into staging |
| reconcile_and_quality_gate | 90 | row accounting against Parquet footers, the check that every removed copy is in the quarantine, plus the error-severity quality checks (`src/kloudkart/quality.py`) |
| marts | 96 | hourly mart from events and lines; promotion figures from the hourly mart |
| other (sources, reference, publish) | 26 | |
| total | 1,147 | |

Spark finishes where Pandas cannot because no step holds the history in memory.
The events phase moved 30.7 GB of aggregation state through memory in bounded
pieces (2.8 GB reached disk). Every one of the 107,933,783 raw events is
accounted for: 107,405,412 curated + 528,371 duplicate copies (each kept in
`curated.quarantine`) + 0 unexplained, and 5,302,360 order lines = 5,081,952
curated + 220,408 superseded copies (also kept) (`lake.audit.reconciliation`).

Where the time goes: the events phase is 74 % of the run and is bound by Parquet
decode and hashing on 4 cores. The big stages keep all four cores busy (task
time / (stage time x 4) = 1.00 for stages 40 and 53, see ADR-004). The raw
files are decoded twice, once for the key scan and once for the write. Merging
both passes would need the whole curated history in memory or on disk once
more, so we kept two cheap scans.

Spill in this run is small outside the events phase: order lines 1,074 MB in
memory and 1 MB to disk, marts none (`evidence/stages/full-2026-12-16-final.md`).
The 15 December run before the memory fix spilled more (order lines 3,322 MB in
memory, 210 MB to disk: `evidence/stages/full-2026-12-15-memory.md`); the
earlier generation (1,108 s) is in `evidence/stages/tuned-full-v2.md`.

### 5. Did the targets hold?

On this history (15-19 December 2026; the final code was measured on 19 December):

| target | measured | runs | verdict |
|---|---|---|---|
| full rebuild < 20 min | **19 Dec, final code: median 1,118.1 s (18 min 38 s)** over three quiet runs (1,112.3 / 1,118.1 / 1,122.6 s, `rebuild-20261219T004147Z-78d953`, `…010037Z-453462`, `…011939Z-f27e29`, `evidence/logs/hardening_2026-12-18.txt`). 17 Dec: median 1,138.6 s (18 min 59 s) over three quiet runs (1,108.9 / 1,138.6 / 1,172.4 s; the last two re-ran the refactored code and published data identical to the first, `evidence/logs/full_rebuild_median_run{1,2}_2026-12-17.log`, `evidence/logs/fingerprint_refactor_check_2026-12-17.tsv`); first run 1,108.9 s with the final settings on a quiet host (4 GB heap, memory outside the heap bounded, startup guard on, one-pass quality gate; 17 Dec); 1,147.2 s before the gate change; 1,139.5 s for the same code without the memory bounds; over 20 min whenever the host is busy (a video call, a virus scan: 1,322-1,401 s) | `rebuild-20261216T151149Z-3fa96e`, `evidence/logs/clean_rebuilds_arena_2026-12-16.log`, `evidence/logs/host_load_clean_rebuilds_2026-12-16.tsv` | **met on a quiet host, 82 s (7 %) to spare at the median, 77-88 s per run (19 Dec)** |
| one month < 3 min, other months untouched | 2025-11: median 164 s over 13 successful runs (144–206 s), 9 under 180 s, 4 over; on 17 Dec with the one-pass gate 158.9, 155.7, 157.2 s (job), identical to the full rebuild. 2026-03, the month holding all 1,852 Finance corrections: 197.5 s on 17 Dec, then **162.8, 170.1, 163.9 s** (job) after the month write was split over the cores (below), identical to the full rebuild. **19 Dec, final code (job):** 2025-11 156.9, 140.4, 158.5 s (median 156.9); 2026-03 149.3, 146.2, 150.4 s (median 149.3); both identical to the published tables (`verify-month`, `reprocess_month-20261219T003316Z-a649e2`, `…003734Z-bb4a02`) | `evidence/runs/prod/reprocess_month-*`, `evidence/logs/month_runs_gate_onepass_2026-12-17.log`, `evidence/logs/month_2026-03_split_write_2026-12-17.log`, `evidence/logs/month_2026-03_split_write_repeats_2026-12-17.log`, `evidence/stages/month-2026-03-2026-12-17.md`, `evidence/verify/prod/2026-03.json` | **met for both months measured, 21-40 s to spare (19 Dec)** |
| month = full rebuild for that month | identical row-for-row for 2025-11 on every table; the 30 event files and 23 order-line files of the other months are the very same files | `python kk.py verify-month 2025-11`, `evidence/verify/prod/2025-11.json` | met |

Month times on 17 December are job times: the sum of the run's own steps, publish included. Run records add 3-4 s of Spark start-up and shutdown, and a `verify-month` run also its comparison with the published tables (89-98 s).

Why the month time moves between 144 and 206 s. The slow runs do the same
work: the stage reports of a 169 s run and a 197 s run
(`evidence/stages/month-2025-11-fast-169s.md`, `...-slow-197s.md`) show the same
input bytes (1,364 MB in order lines), the same shuffle, the same stages and no
spill in either. The heaviest stage, 10 tasks with every core busy, took
31.9 s in one and 40.0 s in the other. A one-month run on 16 December, with the 4 GB heap
but before the memory bounds were added, took 202.2 s (`evidence/logs/month_heap4g_2026-12-16.log`), so the memory fix
is not the cause. The CPU is: a 15 W laptop processor (i7-10510U) whose speed
follows its temperature, measured between 76 % and 132 % of its base clock at
idle on the Balanced power plan. The 4 runs over 180 s are the last 4, taken
after hours of back-to-back load (the last on an otherwise idle host,
`evidence/logs/month_clean_2026-12-16.log`). So the month target is met in a
typical run and missed when the machine is hot: on this box it has no margin
when hot. On a quiet machine, with the final code (19 December), both months
had 21-40 s to spare (140.4-158.5 s).

On the earlier generation (12 December 2026), the same pipeline without the
quarantine of removed copies met both: 18 min 28 s full
(`rebuild-20261212T084220Z-e5ed28`) and 152-169 s for a month (6 runs: 2025-11
x3, 2026-02, 2026-03 x2), identical to the full rebuild for 2025-11, 2026-02
and 2026-03.

Why the full rebuild was slow before the 16 December changes. The run-to-run difference is almost all in
the events phase: 1,018 s against 837 s on 12 December; everything else is
296 s against 271 s. The quarantine of removed copies adds one extra read of
one file (the resend file, 528,371 rows), which is seconds, not minutes. The
machine is the variable. The same day's two earlier full rebuilds show it:

| run (15 Dec) | code | result | evidence |
|---|---|---|---|
| `rebuild-20261215T090507Z-3ac9c1` | before the quarantine change | killed by the kernel in the marts phase after 1,115 s: the container hit its 6 GB limit (`memory.events oom_kill 1`), JVM heap at its 4 GB ceiling (3,999 MB peak) | history server app `local-1797325494027`; `audit.runs` shows "no end record" |
| `rebuild-20261215T133617Z-698049` | before the quarantine change | succeeded in 1,776 s; container memory at the 6 GB ceiling for the run (`memory.peak` 6,144 MB), events phase 1,149 s | `evidence/runs/prod/rebuild-20261215T133617Z-698049.json` |
| `rebuild-20261215T150636Z-70eb9d` | with the quarantine change | succeeded in 1,314 s, no OOM kill | `evidence/runs/prod/rebuild-20261215T150636Z-70eb9d.json` |
| `rebuild-20261215T155055Z-fd051f` | quarantine change, no second raw pass for rejected rows | killed by the kernel in the marts phase after 1,089 s (`oom_kill`) | `evidence/logs/rebuild_full_final.log` (overwritten by the next run); history server app `local-1797349845076` |
| `rebuild-20261215T163159Z-764aec` | same, with memory tracking | succeeded in 1,476 s (events 1,103 s, marts 108 s); 106 MB from the limit at its peak | `evidence/runs/prod/rebuild-20261215T163159Z-764aec.json`, `evidence/logs/memory_rebuild_2026-12-15.tsv`, `evidence/stages/full-2026-12-15-memory.md` |

The killed run is also the incident-drill scenario: it left `main` untouched
and the next run recovered (see the [runbook](../runbooks/recovery.md)).

So the 20-minute target is met on this machine, with little to spare: 8 %
on the earlier generation, 2.3-7.6 % (28-91 s) on this history (1,108.9-1,172.4 s on 17 December) after
the changes below, and 6.4-7.3 % (77-88 s; 1,112.3-1,122.6 s) with the final code on 19 December. The host is a 15 W laptop CPU (Intel i7-10510U, 4 cores,
held at 1.8 GHz under load): the 4-CPU limit caps how many cores Spark uses,
not how fast they are, and anything else running (a video call, a virus scan)
takes from the same cores. Timed runs are therefore taken on a quiet host,
with the host's CPU load logged beside them. The cheapest ways to buy a real
margin are in ADR-001 (one larger machine) and ADR-004.

#### The month write on one core, 17 December

The stage report of a 2026-03 month run (`evidence/stages/month-2026-03-2026-12-17.md`)
showed the curated events write as one task, 23.8 s with 3 of 4 cores idle:
a month is one partition, and the hash distribution that spreads a full
rebuild's 25 months over the cores sends one partition to one task. Month runs
now pass Iceberg an advisory partition size of 64 MB
(`spark.kk.month_write_partition_bytes`; full rebuilds are unchanged), so
Spark splits the month over several tasks. Events phase 74.1 s -> 55.5-60.5 s,
month 197.5 s -> 162.8-170.1 s over three runs (job time); `verify-month 2026-03`
IDENTICAL to the full rebuild on all seven tables. Job times are the sums of the run's own steps in `evidence/runs/prod/reprocess_month-20261217T090228Z-819f92.json` (verify run, comparison excluded), `…090713Z-c1136a.json` and `…091025Z-c73971.json`. Cost: the month's events
are 4 files of ~20 MB instead of one of ~78 MB, which the maintenance job
compacts.

#### Robustness review, 17 December

An independent read of the code found four gaps; each was confirmed and fixed,
with a test where one fits (49 tests passed then; 61 after the second review, 18-19 December, below):

| gap | failure it allowed | fix |
|---|---|---|
| a month run measured lateness only on its own rows | events arriving more than 10 days late for an earlier month were silently left out of that month and noticed only by the next full rebuild | the key scan now measures lateness on every row it reads (one more maximum in the same aggregate, ~2 s on a month) and stops the run before writing (`test_scan_measures_lateness_of_every_row_read`) |
| month runs replaced the dated Finance tags | `finance-<day>-before/after`, the auditors' evidence, moved to whichever month ran last | a month run names its own tags with the month; checked on 2026-03: the full rebuild's `finance-2026-09-18-*` stayed put and `finance-2026-09-18-2026-03-*` were added |
| the duplicate-key result was never released | held in memory through the later, heavier phases | released at the end of the events phase |
| caches were not released when a check stopped a phase | a leak if jobs are run repeatedly in one session | `try/finally` around the order-line and correction caches |

#### Second robustness review, 18-19 December

A second independent read of the code listed ten findings; eight were fixed,
one was reverted after measuring and one was rejected with a reason. 61 tests pass.

| finding | failure it allowed / cost | fix |
|---|---|---|
| a failed audit tag failed a published run | main had moved, but the run said "failed", inviting a wrong rollback | the run records `published` before tagging; tag errors are listed, not raised |
| the disk watchdog cancelled once | jobs started after the trip kept writing | it cancels on every tick until stopped, and survives its own errors |
| the correction MERGE scanned the whole table | every month run read every month | the MERGE is bounded by the order-time range of the lines it changes; a broadcast semi-join reads only the named lines |
| `verify-month` read its reference outside the lock | a concurrent publish could change the reference mid-check | the reference is read under the lock; pending migrations refuse the run |
| tables created before the lock | two runs could race on table creation | created after the lock; a failure releases the lock |
| one exit code for every failure | a scheduler could not tell "retry later" from "needs a person" | 75 = retry later (lock, disk), 65 = data or contract problem, 1 = other (`runbooks/recovery.md` §1) |
| the month comparison ran `exceptAll` twice | two full passes per table | one tagged pass counts both directions: 98 → 48-52 s (2025-11) |
| the maintenance report was lost on a failure | no record of what was done | written in `finally`, with the tables finished so far |
| keep the ranked order copies on disk (finding 4) | – | **reverted**: measured no gain (order_lines 118.5 vs 117.8 s) |
| one shared order-line aggregate (finding 8) | – | **rejected**: the quality check must recompute from the curated table, or it would check the marts against themselves |

**Tie-break, kept on purpose.** Splitting kept copies from superseded ones
evaluates the ranking twice. Two copies of one line in one export file would
tie on export time and file name, and the two evaluations could pick different
winners, so a line could end up kept twice or nowhere. A hash of the whole row
is now the last sort key (`test_tied_copies_in_one_file_split_the_same_way_every_time`).
It costs about 6 s on a rebuild (order_lines median 124.0 s, against 117.8 s):
no cheaper key exists, because the exports carry no line number.

**Measured on 19 December** (quiet host, CPU load 7 % before the first run, the
streaming lab stopped), job seconds, three runs each:

| phase (median) | 17 Dec | 19 Dec |
|---|---:|---:|
| finance corrections, rebuild | 24.5 | **15.2** |
| events, rebuild | 827.6 | 802.2 |
| order lines, rebuild | 117.8 | 124.0 (tie-break) |
| marts, rebuild | 85.4 | 98.6 (no change touched it; old range 85-111) |
| **full rebuild, total** | **1,138.6** | **1,118.1** |
| month 2025-11 | 157.2 | 156.9 |
| month 2026-03 (all Finance corrections) | 163.9 | **149.3** |

Both months re-verified IDENTICAL to the published tables first. The rebuild
reconciles with 0 unexplained: orders 220,408 duplicates removed = 220,408 in
the quarantine, clickstream 528,371 = 528,371; after the six month runs the
quarantine still holds exactly those rows.

#### Why two runs were killed: memory outside the Java heap

The run at 16:32 (4 GB heap) recorded the container's memory every 2 s
(`src/bench/mem_sampler.sh`, `evidence/logs/memory_rebuild_2026-12-15.tsv`)
and Spark's process-tree metrics. Peaks:

| what | peak | note |
|---|---:|---|
| container, all memory (cgroup `memory.current`) | 6,144 MB | at the 6 GB limit from minute 2; the kernel keeps it there by evicting page cache |
| memory that cannot be evicted (`anon`) | 6,038 MB | in the marts phase; 106 MB short of a kill |
| Java process, resident | 5,477 MB | 4 GB heap (full, Spark reports 3,886-4,000 MB) + ~1.5 GB outside the heap: compression buffers, garbage-collector and thread memory, direct buffers |
| Python driver process | 704 MB | the PySpark driver; it peaks while query results and plans come back |

Spark's own process-tree metrics for the same run agree: Java resident
5,478 MB (heap 4,073 MB) and Python 674 MB, 6,152 MB together. Java plus Python
need up to ~6.2 GB of memory that cannot be evicted in a 6 GB container. Spark
spills its own heap safely, but nothing limits the memory outside it, so
whether a run survives the marts phase (many small jobs at once) depends on
timing: 3 of 5 survived. In `local` mode Spark reserves no "memory overhead"
for that part, as it would on a cluster, so we must leave the room ourselves.

The fix keeps the lab's 4 GB heap and bounds the memory outside it. Each
part was measured on full rebuilds on 16 December:

1. **Native caps** in `spark-defaults.conf` (`spark.driver.extraJavaOptions`):
   direct buffers 256 MB, metaspace 256 MB, code cache 128 MB, thread stacks
   512 KB. If a cap is reached Java fails with a clear `OutOfMemoryError`
   instead of the kernel killing the container. Alone they were not enough:
   one of two runs was still killed in marts (Java 5.4 GB resident).
2. **`MALLOC_ARENA_MAX=2`**, set by `kk.py` for every job. glibc gives each
   busy thread its own malloc arena, and that was what kept growing outside
   the heap. With 2 arenas no run was killed (3 full rebuilds). 4 arenas was
   measured too and was slower (1,224 s against 1,147 s) with a Python peak
   388 MB higher, so 2 stays.
3. **A startup guard** (`src/kloudkart/memory_guards.py`). Spark starts Java
   with `-XX:+IgnoreUnrecognizedVMOptions`, so a misspelled option would be
   dropped silently and the kills would come back. The guard reads the values
   the running JVM actually uses and stops the job before it touches a table
   if one differs; the live values are stored in every run record.
4. **A narrower duplicate-key scan** (`src/kloudkart/events.py`). It no longer
   hashes the full content of all 108 M rows, so the wide text columns are not
   decoded for it; whether duplicated copies agree is checked on the few files
   that hold them (8 files). Its shuffle fell from 0.42 to 0.14 GB on the 25 %
   copy, and the result is identical: fingerprints of events, quarantine and
   two marts match the earlier code exactly
   (`evidence/logs/fingerprint_bench_2026-12-16.tsv`; run `before_rewrite` was a window-strategy probe, which keeps no duplicate copies, so only its quarantine differs).

The Parallel collector was also tried instead of G1 and rejected: every phase
was slower (1,322 s) and the peak was no lower. Merging post-shuffle
partitions to 32 MB instead of 128 MB (`src/kloudkart/session.py`) removed the
1.62 GB spill of the duplicate-key checkpoint and halved marts. The container
limit (4 CPU, 6 GB) is unchanged throughout.

| run started (16 Dec) | settings | host | result | peak anon / Java / Python MB |
|---|---|---|---|---|
| 10:24, 10:44 | 4 GB, native caps (direct 512 MB) | quiet | 1,204 s, 1,189 s | 6,000 / 5,440 / 707 |
| 11:59 | + narrow key scan | quiet | 1,140 s | 5,523 / 4,987 / – |
| 12:18 | same | quiet | **killed in marts at 12:38** (exit 137) | 6,072 / 5,513 / 701 |
| 13:01 | + 2 arenas, Parallel GC, direct 256 MB, 512 KB stacks | busy (video call) | 1,322 s | 5,584 / 5,016 / – |
| 13:24 | same with G1 | busy (video call) | 1,401 s | 5,641 / 5,076 / 664 |
| 15:11 | **final: G1, 2 arenas, caps, guard on** | quiet (CPU 60 %, Defender 6 %) | **1,147 s** | 5,616 / 5,066 / 696 |
| 15:31 | same with 4 arenas | quiet (CPU 63 %, Defender 7 %) | 1,224 s | 5,615 / 5,049 / 1,084 |
| 17:46 | final + quality gate reads events once | **busy** (CPU 76 %, Defender up to 197 %, a 3-min stall in marts) | 1,614 s (gate **51 s**) | |
| 18:18 | same | **busy** (CPU 71 %, Defender up to 82 %) | 1,372 s (gate **58 s**) | |

The final settings leave ~530 MB below the 6 GB limit at the peak: no run
with all of the bounds above was killed, and the highest peak was 5,616 of
6,144 MB. The memory
sampler (`src/bench/mem_sampler.sh`) is how to re-check it after any change.
Evidence: `evidence/logs/clean_rebuilds_arena_2026-12-16.log`,
`evidence/logs/memory_clean_rebuilds_arena_2026-12-16.tsv`,
`evidence/logs/host_load_clean_rebuilds_2026-12-16.tsv`,
`evidence/logs/confirm_full_rebuilds_*_2026-12-16.log`. Settings measured on
the 25 % copy and rejected (within the 375 s / 375 s noise of identical runs):
a hashed dedupe key 372 s, 128 shuffle partitions 386 s, both 401 s
(`evidence/logs/optimise_ladder2_2026-12-16.log`).

Why not under 10 minutes on this machine: decoding the 108 M events once
costs ~130 s and writing the curated table ~260 s, so read plus write alone is
~390 s before any check; the other phases add ~320 s
(`evidence/logs/events_cost_probe_2026-12-16.log`, 25 % copy, scaled 4x).

The first full rebuild on the earlier generation (before the fixes in §3) took
29 min 23 s (1,763 s) under host swap (`evidence/stages/tuned-full-under-swap.md`).
The first month reprocess failed safely (`evidence/stages/month-2025-11-failed.md`):
Iceberg refused a delete that would split files, and we fixed it with
delete-then-append on the marts.

### 6. The single-machine alternative, actually run

DuckDB 1.4.1 running the same algorithm (`src/bench/duckdb_pipeline.py`), wrapped
in the same memory probe. Commands: `python kk.py duckdb laptop 1` and
`python kk.py duckdb spark 1`, with the DuckDB memory limit set through
`KK_DUCKDB_MEM` (e.g. `KK_DUCKDB_MEM=3GB`). Full table and observations:
`evidence/baseline/single_machine.md`.

| box | DuckDB limit | result |
|---|---|---|
| laptop 2 CPU / 2 GB | 1.5 GB, 1 GB | OOM-killed in 8-9 s |
| Spark box 4 CPU / 6 GB | 5 GB | did not finish: grew to 6.2 GB resident (over its own limit), then paged without progress (58 M major faults); stopped at 854 s |
| Spark box 4 CPU / 6 GB | 3 GB | same: 6.2 GB within 15 s, ~68,000 major faults/s, spill stalled; stopped at ~6 min |

DuckDB got a fair configuration: keyed duplicate removal on narrow keys,
`preserve_insertion_order=false`, a spill directory, and threads equal to
CPUs. An earlier attempt with the window duplicate removal (laptop box, 1 GB)
filled its 8 GB spill cap at 86 s. On the Spark box the runs paged at about
35 % memory pressure without progress (moved here from
[ADR-001](../decisions/ADR-001-distributed-processing.md), option B).

Scale ladder on this history (15 December; command
`python kk.py duckdb BOX 1 DATASET`, e.g. `python kk.py duckdb spark 1 scale_0.25`):

| box | data | result | time | peak (cgroup) |
|---|---|---|---|---|
| laptop 2 CPU / 2 GB | 2 % (dev) | OOM-killed | 27.6 s | 2.00 GiB |
| laptop 2 CPU / 2 GB | 25 % | exit 137 (probe died with it, not corroborated) | < 1 min | not recorded |
| Spark box 4 CPU / 6 GB | 25 % | OOM-killed | 35.6 s | 6.00 GiB |
| Spark box 4 CPU / 6 GB | 50 % | OOM-killed | 23.3 s | 6.00 GiB |

Largest scale DuckDB survives, as built: none. Its failure does not scale with
volume. Every copy has the same ~9,230 files, and memory hits the limit within
25–35 s at 2 % as at 100 %. The cause is per-file reader state that DuckDB
does not count against `memory_limit`, not the 108 M keys this section first
blamed (at 2 % there are ~2 M).

Conclusion on the raw layout: one DuckDB query over every file does not fit
either box. Spark's per-task memory bound is what lets the same box finish.

**DuckDB over merged raw files, 18 December.** The test left open above. The
clickstream's 9,233 files were merged into 459, one per arrival folder, each row
keeping its original file path (`python kk.py compact history`, 129.4 s,
107,933,783 rows in and out). One change to the DuckDB build: the duplicate step
now runs in two passes, as Spark's key scan does. In one pass it kept a
~100-byte string for each of the 108 M ids and was killed. Full table:
`evidence/baseline/single_machine.md`, rows 10-16.

| box | data | result | time | process peak |
|---|---|---|---|---|
| laptop 2 CPU / 2 GB | 2 % merged | finished (the raw 2 % copy, same code, was killed) | 18.3 s | 0.97 GiB |
| Spark box 4 CPU / 6 GB | 100 % merged | **finished, two runs** | **746.1 s, 773.9 s** | 4.95 GiB; more than 8 GB of spill on disk |
| Spark box 4 CPU / 6 GB | 3x merged | failed in the events write, out of DuckDB memory | 1,113.1 s | 4.89 GiB |

Same answer as Spark: 107,405,412 curated events and 5,081,952 order lines, and
all 74 promotions identical on every figure compared
(`src/bench/compare_promo.py`).

What it does not yet show. The DuckDB build is the core computation only: no
Iceberg tables (so no write-audit-publish, tags or time travel), no quality
gate, quarantine or Finance outcome tables, and no one-month re-run, the
3-minute target. Those are what a replacement would have to add, and measure,
before it could replace the Spark pipeline
([ADR-001](../decisions/ADR-001-distributed-processing.md), decision 4).

### 7. Three times the volume

**The answer, measured on 19 December on a stored 3x copy and the final code:
this box (4 CPU / 6 GB) misses both targets at 3x. The full rebuild does not
finish (killed by the memory limit); a month takes 310-433 s.** Details and
evidence in the second table below.

How we got there. First, on 12 December, only parts of the job were run at 3x,
with `src/bench/scale.py` (`python kk.py scale --replicas 3 --scope 2025-11`),
which replicates rows in flight with distinct ids, so no 3x copy is stored; a
full 3x rebuild then needed ~25 GB of free disk that the machine did not have.
Those part-runs were on the earlier generation (see the note at the top), and
their ratios gave an estimate. Evidence: `evidence/scale/scale_test.jsonl`.

| measured | 1x | 3x | 3x / 1x |
|---|---:|---:|---:|
| events phase, month 2025-11 (7.2 M raw rows) | 71.5 s | 159.1 s | 2.23 |
| key scan, full history (108 M raw rows) | 418.0 s | 958.1 s | 2.29 |
| duplicate ids found | 429,929 | 1,289,787 | 3.00 (exact) |

The month row is 2025-11: 7.2 M raw rows -> 4.66 M curated at 1x. The full
key scan read 323,917,986 rows at 3x (108 M -> 324 M), and duplicates stay
duplicates inside each copy, so the duplicate count is exactly 3 x 429,929.

The estimate those ratios gave was 43-55 min for a rebuild and 4-8 min for a
month. On 19 December both were run for real on a stored 3x copy, the final
code and a quiet host (evidence: [`evidence/scale/full_x3_2026-12-19/`](../evidence/scale/full_x3_2026-12-19/README.md)).
The copy is made by `src/bench/replicate_history.py`: every file kept, plus two
copies with `#1` / `#2` appended to the ids (the supplied generator stops at
`--scale 2.0`); checked first on the 2 % copy, where every count and the
booked net came out exactly 3x. It is run with `python kk.py replicate 3 history`
and leaves a manifest beside the copy (file and row counts, one SHA-256 per file):
323,801,349 clickstream rows, exactly 3 x 107,933,783.

| measured, 19 December | at 3x | at 1x | target | verdict |
|---|---:|---:|---:|---|
| full rebuild | **did not finish**: events phase 3,937.8 s (4.9x the 1x phase), then killed by the 6 GB memory limit (exit 137, `OOMKilled=true`) about 6 min into `order_lines` | 1,118.1 s | 20 min | missed, and fails |
| one month (2025-11) | 310.2, 432.9, 318.7 s (events phase 140.5-160.2 s) | 140.4-158.5 s | 3 min | missed |

So the estimate was too kind to the rebuild. The events phase grew 4.9x, not
2.3-3x, and the run's own event log shows why (`evidence/stages/x3-full-rebuild-killed-2026-12-19.md`):

| events phase | 1x (16 Dec final run) | 3x (19 Dec, killed run) | 3x / 1x |
|---|---:|---:|---:|
| stage time | 780 s | 3,914 s | 5.0 |
| shuffle written | 5,078 MB | 15,572 MB | 3.1 |
| spilled from memory | 12,936 MB | 90,563 MB | 7.0 |
| spilled to disk | 167 MB | 2,971 MB | 17.8 |

Shuffle grew with the data, but spill grew far faster: at 3x the sort and
aggregation no longer fit in the heap. The next phase then hit the container's
memory limit (exit 137; Docker's `OOMKilled: true` for that container's
lifetime, `evidence/scale/full_x3_2026-12-19/docker_inspect_state.json`). The month
re-run scales close to the estimate (about 2.1x). Limits of this run: one
rebuild attempt; and because the rebuild never published, the month runs
updated the bench tables of a smaller build, so their marts phase is probably
faster than a real 3x month would be; and host load was not logged during it.
The killed run published nothing.
ADR-001 sets out what that means for buying hardware.

## Before / after

All on the Spark box (4 CPU / 6 GB), one change at a time. The details, with
evidence paths, are in §3, §4, §5 and §8 below.

| Query / stage | Before | After | Change |
|---|---|---|---|
| Full rebuild, 10 % sample: Spark 4.1 defaults -> production profile `tuned` (§3a) | 330 s, 12,171 tasks | 220-230 s, 692 tasks | -100 to -110 s |
| Marts phase, 10 % sample: adaptive execution off -> on (§3a) | 108 s (3,672 tasks) | 56 s (704 tasks) | -52 s |
| Events phase, 10 % sample: defaults -> driver-side listing, 1 MB open cost (§3a) | 194 s | 121 s | -73 s |
| Shuffle written, 10 % sample: defaults -> zstd shuffle files (§3a) | 1,337 MB | 611 MB | about half |
| Duplicate removal, full history: window over full rows -> narrow key scan (§3b) | 10.7 GB shuffled, 69 GB spilled | 1.6 GB shuffled, 1.1 GB spilled to disk | far less data moved |
| Events write, full history: range -> hash distribution (§3b) | sampling 163 s + 126 s, write 460 s with 3.3 GB spill | no sampling stages, write 217 s, no spill | events phase 1,434 s -> 832 s of stage time |
| Full rebuild, earlier generation: both fixes (§3b) | 1,763 s (29 min 23 s; host swapping) | 1,108 s (18 min 28 s) | -655 s |
| Events write, 25 % copy: `distribution-mode=none` (§3c) | 386.8 s, 26 files | 385.9 s, 353 files | within noise; rejected |
| Events write, 25 % copy: zstd level 1 instead of 3 (§3c) | 386.8 s, 430 MB | 398.7 s, 453 MB | within noise, 5 % more bytes; rejected |
| Events phase, 25 % copy: read raw once, keep on disk (`persist(DISK_ONLY)`) (§3d) | 212.6 s | 296.3 s | +39 %; rejected |
| Quality gate: two scans -> one narrow pass (§3d) | 25-30 s (25 % copy); 90 s (full) | 19.3 s; 51 s and 58 s | -6 to -11 s; -32 to -39 s |
| Duplicate-key scan shuffle, 25 % copy: full hash -> narrow scan (§5) | 0.42 GB | 0.14 GB | -0.28 GB, identical output |
| Full rebuilds killed for memory: nothing bounded -> native caps, 2 arenas, guard (§5) | 2 of 5 killed (peak anon 6,038 MB) | 0 killed (peak anon 5,616 MB) | ~530 MB headroom |
| Month 2026-03: one write task -> 64 MB advisory partitions (§5) | 197.5 s (events phase 74.1 s) | 162.8-170.1 s (events 55.5-60.5 s) | -27 to -35 s |
| Finance corrections, rebuild: whole-table MERGE -> bounded MERGE (§5) | 24.5 s | 15.2 s | -9.3 s |
| Month 2026-03: same change (§5) | 163.9 s | 149.3 s | -14.6 s |
| Month comparison (`verify-month`): `exceptAll` twice -> one tagged pass (§5) | 98 s | 48-52 s | about half |
| 90-day query, six months of events: raw exports -> monthly zstd (§4) | 3.42 s, 537 MB, 186 files | 1.65 s, 260 MB, 4 files | about 2x faster |
| Two-hour flash query: raw exports -> monthly zstd (§4) | 0.74 s, 537 MB | 0.30 s, 78 MB | about 2.5x faster |
| All tables on disk: maintenance run 3 (§8) | 17.57 GB, 2,356 files | 2.28 GB, 705 files | -15.29 GB |

### 3. Tuning: before and after

There are two kinds of evidence. The ladder is the same full rebuild of a 10 %
sample (10.8 M events, but the full 9,198 + 25 files, so per-file costs are at
full scale) under one profile at a time, each step its own Spark application
with a stage report from the history server. The full-scale fixes are the two
changes found in the stage evidence of the first full rebuild, measured on the
whole history.

| | |
|---|---|
| Command | `python kk.py tuning` (profiles in `src/kloudkart/session.py`; runs with `KK_ENV=bench`, so production tables are never touched) |
| Where | Spark box, 4 CPU / 6 GB, one step at a time, nothing else running |
| Evidence | `evidence/tuning/ladder.jsonl` (wall time, app id per step), `evidence/stages/tuning-<step>.{md,json}` (stages, tasks, shuffle, spill, skew) |

#### 3a. Partitions, shuffle and adaptive execution (10 % sample)

| step | change from the step above | wall s | tasks | shuffle written MB | spill to disk MB | events phase s | marts phase s (tasks) |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | Spark 4.1 defaults (adaptive execution already on) | 330 | 12,171 | 1,337 | 0 | 194 | 56 (704) |
| 2 | adaptive execution off | 394 | 18,477 | 1,368 | 0 | 199 | 108 (3,672) |
| 3 | still off, shuffle partitions 200 -> 48 | 316 | 12,072 | 1,336 | 0 | 180 | 76 (936) |
| 4 | production profile `tuned`: adaptive on, 64 partitions coalesced to 128 MB, small files packed into one read task (1 MB open cost), driver-side file listing, zstd shuffle files, 75 % of heap for execution | 230 | 692 | 611 | 0 | 121 | 61 (284) |
| 7 | step 4 repeated at the end (noise check) | 220 | 692 | 611 | 0 | 112 | 62 (284) |

Adaptive execution matters most on the small stages. Turning it off (step 2)
adds 64 s, almost all in the marts (56 s -> 108 s), because without it every
small aggregation runs 200 tasks of a few kilobytes each. Fixing the partition
count by hand (step 3) recovers part of that; adaptive coalescing does it per
stage without a guess.

At this scale the cost was tasks, not data. Defaults ran 12,171 tasks for
10.8 M events, 9,811 of them in the events phase: Spark listed the 9,198 files
with a distributed job (one task per file) and packed only a few micro-batch
files into each read task (4 MB default open cost). With driver-side listing and
a 1 MB open cost the events phase runs 189 tasks and takes 121 s instead of
194 s.

zstd for shuffle files halves the bytes the shuffle writes to the laptop disk
(1,337 -> 611 MB here; 6.1 GB instead of ~12 GB in a full rebuild), and that is
what the disk guard watches.

Run-to-run noise: steps 4 and 7 are the same profile and took 230 s and 220 s,
so differences under ~5 % are not evidence.

#### 3b. The two full-scale fixes (whole history)

| change | before | after | evidence |
|---|---|---|---|
| Duplicate removal on narrow keys instead of a window over full rows (ADR-003): one aggregate over (event id, hash of the payload, file order) finds the 429,929 duplicated ids and accounts for every row in the same pass; the write keeps the first copy with a broadcast join | window: 10.7 GB shuffled, 69 GB spilled (live snapshot of the first build) | key scan: 1.6 GB shuffled, 1.1 GB spilled to disk | `evidence/stages/v1-window-dedupe-full-live-*.json`, `tuned-full-v2.md` stage 40 |
| same, on the 10 % ladder sample | step 5: 270 s, 1,011 MB shuffled, 670 MB to disk | step 4/7: 220-230 s, 611 MB, 0 MB | `tuning-5-tuned-window-dedupe.md` |
| Hash write distribution instead of range (migration M003; ADR-004): range sampling re-read all raw files twice and its write spilled | v1: sampling stages 163 s + 126 s, write stage 460 s with 3.3 GB spill | v2: no sampling stages, write stage 217 s, no spill | `tuned-full-under-swap.md` vs `tuned-full-v2.md` |
| same, on the 10 % ladder sample | step 6: 258 s, 200 MB to disk | step 7: 220 s, 0 MB | `tuning-6-tuned-range-write.md` |
| Both together, full rebuild | 1,763 s (29 min 23 s; host swapping, so partly inflated) | 1,108 s (18 min 28 s) | `evidence/runs/prod/rebuild-*` |

Settings we tried and did not keep: daily partitions and sorted files (§4,
ADR-002), and a smaller `maxPartitionBytes` to even out input splits (ADR-004:
the big stages already keep all four cores busy, so it would add tasks and gain
nothing).

#### 3c. The events write, one setting at a time (25 % copy, 15 December)

The write is the largest stage left (§2: shuffle 4.5 GB, write 248 s), so two
write settings were tried, each alone, with the production settings at both
ends to measure the noise between identical runs. Command:
`python kk.py tuning scale_0.25 write`. Rows: `evidence/tuning/ladder.jsonl`;
stage reports: `evidence/stages/tuning-w*.md`.

| run | setting changed | job s | events phase s | events shuffle MB | files written | MB written |
|---|---|---:|---:|---:|---:|---:|
| w1 baseline | none (production) | 386.8 | 248.7 | 1,486 | 26 | 430 |
| w2 | `distribution-mode=none` (no shuffle by month before the write) | 385.9 | 242.2 | 420 | **353** | 436 |
| w3 | zstd level 1 instead of 3 | 398.7 | 262.6 | 1,486 | 26 | **453** |
| w4 baseline again | none | 424.0 | 270.4 | 1,486 | 26 | 430 |

Identical runs differ by 37 s (9 %), and neither change is outside that range.
Distribution `none` really removed 1.07 GB of shuffle, but the work did not
shrink. Without the shuffle, each read task writes to every month its rows
belong to, so 13.5x the files came out (353 instead of 26). Readers and
maintenance would pay for those files, and the run saved nothing measurable.
zstd level 1 wrote 5 % more bytes and was no faster: compression is not
where the write's CPU goes. **Both rejected; production settings unchanged.**
What does cost time is the CPU work itself (decode, hash, dedupe, encode) on 4
cores, which is ADR-001's case for more cores, not a different setting.

#### 3d. Simpler designs for the events phase, measured against this one (25 % copy, 16 December)

Before keeping the two-pass design (a narrow duplicate-key scan, then the
write), the simplest alternatives were built and timed on the same copy, in the
same container, each writing a throw-away Iceberg table partitioned by month.
Script: `src/bench/events_design_probe.py` (`costs` and `designs` modes); logs:
`evidence/logs/scan_cost_probe_2026-12-16.log`,
`evidence/logs/design_probe_2026-12-16.log`,
`evidence/logs/path_join_probe_2026-12-16.log`.

| design | s | curated rows | keeps the earliest file's copy | can list the copies it dropped |
|---|---:|---:|---|---|
| S0 no de-duplication (the floor, wrong result) | 92.4 | 26,962,827 | - | - |
| S1 `dropDuplicates(["event_id"])` | 116.5 | 26,830,839 | no, an arbitrary copy | no |
| S2 one pass, `min_by(struct, file_seq)` per id | 178.2 | 26,830,839 | yes | no |
| S4 one pass, `min(struct(file_seq, ...))` per id | 221.6 | 26,830,839 | yes | no |
| S5 narrow `min(file_seq)` per id, then a semi-join | 182.8 | 26,830,839 | yes | no |
| **S3 this design: narrow key scan (85 s) + write (70 s)** | **~155** | 26,830,839 | yes | **yes** (quarantine) |

Every design that keeps the earliest copy is slower than this one: a one-pass
grouping carries every column through the shuffle, and struct aggregates fall
back to a slower aggregate. `dropDuplicates` is faster only because it does
less: the copy it keeps changes from run to run, and it cannot say which copies
it dropped, so the quarantine and the row reconciliation would no longer hold.
**This design is kept.**

One duplicate read was found outside the events phase and removed: the
reconciliation and the quality checks each scanned all 107 M curated events.
They now share one narrow pass grouped by day (~730 rows), and add up the
same sums and maxima in Python (`quality.event_day_summary`). On the 25 % copy
the gate fell from 25-30 s to 19.3 s, and all 14 check values printed by the
run were identical to the run before (`evidence/logs/opt_gate_onepass_bench_2026-12-16.log`).
On the full history it fell from 90 s to 51 s and 58 s in two runs. Both full
runs were on a busy host, so their totals (1,614 s, 1,372 s) are not
comparable. A quiet run on 17 December confirmed it: **1,108.9 s** (events
810, order lines 120, gate 49, marts 85; host CPU 64 %;
`evidence/logs/full_rebuild_quiet_2026-12-17.log`,
`evidence/logs/host_load_quiet_2026-12-17.tsv`). Also measured and
rejected: zstd shuffle compression (events 224 s against 225 s) and the
file-path join (about 1 s): the events phase is CPU-bound in decoding,
grouping and encoding.

Reading the raw events once and keeping the checked rows on local disk for
the write (`persist(DISK_ONLY)`, the single-job form of a "raw landed" table)
was also built and measured on the 25 % copy, back to back with the same code
without it: events phase **296.3 s with it against 212.6 s without** (+39 %),
same output (26,830,839 rows, 131,988 copies in quarantine, 0 unexplained,
all checks passed). Writing every decoded column to disk and reading it back
costs more than decoding the raw Parquet a second time when the raw files sit
on a fast local disk; it would pay where reads are expensive (object
storage), which is ADR-001's production path. Rejected; the small duplicate-key
result is still kept, with `persist` instead of `localCheckpoint` so that a
lost piece is recomputed instead of failing the job (no measurable cost).
Logs: `evidence/logs/opt_events_reuse_{off,persist}_bench_2026-12-17.log`.

**The "raw landed" table, the next step when the data grows or moves to
object storage** (moved here from ADR-001). Each raw file would be loaded once,
on arrival, into a permanent, compacted Iceberg table, and rebuilds and month
runs would read that table instead of ~9,200 small raw files. Its single-job
form, measured above, was rejected: 39 % slower on a fast local disk. The
landed table pays where each read of the raw files is slow or billed, which
this machine is not.

The per-row checks were also timed alone (narrow columns, 25 % copy): reading
12.4 s, all reject rules 29.4 s, the month label, the arrival bound and the
catalogue join each free within noise. The cost of the key scan is its
aggregate (85 s), grouping 27 M mostly unique ids to find the 0.5 % that repeat.

What this means for the full history: even S0, which does no
de-duplication, scales to about 6 minutes for the events phase; with the other
phases (~5.5 min) no design that does the required work (de-duplicate,
quarantine, reconcile, gate, marts) comes under ~11-12 minutes on this 4-core
laptop.

### 4. File layout experiments

The full write-up and decision are in
[ADR-002](../decisions/ADR-002-table-layout.md). Command: `python kk.py layout`
(`src/bench/layout.py`). Data: the last 6 months of curated events (31.6 M rows)
copied into throw-away tables. Three queries in the shape of real questions,
each run once to warm up and three times measured (median); bytes and files come
from Iceberg's scan metrics. Evidence: `evidence/layout/layout_experiments.{md,json}`. Machine: Spark container 4 CPU / 6 GB,
Spark 4.1.2 `local[4]`; host i7-10510U 4C/8T, 31 GB.

| layout | files | MB | write s | Adwoa 90 days: s / MB read / files | flash 2 h: s / MB read | full scan s |
|---|---:|---:|---:|---|---|---:|
| raw exports as they arrived | 186 | 537 | - | 3.42 / 537 / 186 | 0.74 / 537 | 3.08 |
| monthly, zstd, unsorted (chosen) | 7 | 503 | 95 | 1.65 / 260 / 4 | 0.30 / 78 | 0.89 |
| monthly, zstd, sorted | 11 | 499 | 136 | 1.53 / 259 / 6 | 0.29 / 78 | 0.79 |
| daily, zstd, sorted | 188 | 472 | 139 | 1.83 / 240 / 93 | 0.15 / 3 | 1.38 |
| daily, 8 MB files (un-compacted daily writes) | 184 | 472 | 108 | 1.69 / 239 / 91 | 0.13 / 3 | 1.28 |
| unpartitioned, sorted | 5 | 503 | 138 | 1.49 / 283 / 3 | 0.42 / 110 | 0.83 |
| monthly, snappy | 12 | 699 | 135 | 1.41 / 362 / 7 | 0.30 / 109 | 1.02 |
| monthly, gzip | 11 | 493 | 154 | 1.36 / 255 / 6 | 0.34 / 77 | 0.77 |

zstd is 28 % smaller than snappy for the same speed. Daily partitions read 17x
more files for no gain on Adwoa's 90-day question; they win only the 2-hour
flash query, which already takes 0.3 s. Sorting inside files costs 43 % more
write time and buys no file skipping on these queries. The raw exports are 2-4x
slower to query than any curated layout.

#### Partition evolution of the hourly mart (M006)

Moved here from [ADR-002](../decisions/ADR-002-table-layout.md), which records
the decision. Evidence: `evidence/iceberg/prod/iceberg_operations.md` §4 (the
production migration) and `evidence/iceberg/prod/partition_evolution.md` (the
replay).

The hourly mart was first partitioned by year: at ~45 k rows a year, the
smallest layout. The month reprocess then showed the cost. It replaces one
month of the mart with a DELETE that rewrites the whole year's file to drop
one month, which rewrites eleven months that did not change. M006 changed the
spec to `months(hour_start)` on the existing production table, with no
rebuild:

* `ALTER TABLE ... REPLACE PARTITION FIELD years(hour_start) WITH
  months(hour_start)` is one metadata commit. On production the main snapshot
  (4009715117846712492), the 3 data files and the totals (87,720 rows, net GHS
  22,741,874,800.22, 160,867,940 views) were identical before and after. The
  migration checks this itself and fails if anything was rewritten.
* Iceberg keeps both specs. The old yearly files are still read and pruned by
  their own spec. Only files written from then on use the monthly one, so the
  table moves to the new layout one write at a time. The first month
  reprocess after M006 (2025-11) deleted the month from the 2025 year file.
  That wrote the other 11 months (40,200 rows) as 11 monthly files, and
  appended November as a 12th. The 2024 and 2026 year files were not touched
  and are still in the yearly spec (2 files, 43,920 rows). Every later
  reprocess of a 2025 month now rewrites one month file, not the year. The
  month check still found the result identical to the full rebuild
  (`evidence/verify/prod/2025-11.json`). Later rebuilds and maintenance have
  since rewritten every file, so production now holds only monthly files and
  the mixed snapshots have expired. To show the mixed state,
  `python kk.py partition-evolution` replays M006 on a copy of the table and
  reproduces exactly these numbers (2 yearly files, 43,920 rows; 12 monthly
  files, 43,800 rows; totals equal to production at every step):
  `evidence/iceberg/prod/partition_evolution.md`.
* Consequence to know: until the next full rebuild the table mixes specs.
  Readers do not see it. But a query for one month in a year still in the old
  spec opens that whole year's file (0.32 MB against 0.11 MB for the 2024-11
  query in the replay). A full rebuild, or a compaction run with
  `rewrite_data_files` (it writes with the current spec), finishes the move.

### 8. Table maintenance: compaction, snapshot expiry, orphan clean-up

| | |
|---|---|
| Command | `python kk.py maintain` (`src/kloudkart/jobs/maintenance.py`): per published table, drop the staging branch if its snapshot is already published, compact small files (`rewrite_data_files`, target 128 MB), expire snapshots (older than `--retain-days 7`, keeping the last `--retain-last 10` and every tagged snapshot), remove orphan files |
| Evidence | `evidence/maintenance/prod/*.json` (before/after per table), `evidence/logs/maintenance_final.log` |

Run 1, the morning after the first rebuild (`maintenance-20261212T072601Z-43217f`,
the policy's first real test). The events table's staging branch still pinned
the pre-rebuild files, so expiry could not remove them. Once the branch was
dropped (it was already published), expiry removed 54 data files:

| events | before | after |
|---|---:|---:|
| snapshots | 2 | 1 |
| files on disk (data + metadata) | 101 | 47 |
| bytes on disk | 3.26 GB | 1.66 GB |

Run 2, end of day (`maintenance-20261212T113133Z-3496dc`, 110 s), after a full
rebuild, six month reprocesses and five migrations had each committed new
snapshots:

| table | data files before -> after | files < 16 MB | what compaction did |
|---|---|---|---|
| finance_corrections | 64 -> 1 | 64 -> 1 | the MERGE left one tiny file per shuffle partition |
| events | 30 -> 26 | 3 -> 2 | 7 small files left by month reprocesses rewritten into 3 (avg 59 -> 68 MB) |
| hourly_activity | 6 -> 3 | 6 -> 3 | the month reprocesses' delete-then-append pieces merged |
| daily_category_activity | 6 -> 3 | 6 -> 3 | same |
| promo_baseline_days | 4 -> 1 | 4 -> 1 | |
| order_lines | 24 -> 24 | 24 -> 24 | nothing to do: one ~4.7 MB file per month, and compaction never merges across partitions; small by nature (ADR-002) |

Expiry removed nothing in run 2, and that is the policy working as intended:
every snapshot was younger than 7 days, and those are what the
[runbook](../runbooks/recovery.md)'s rollback and Adwoa's time travel rely on. The cost is
visible. The events table held 5.6-5.9 GB on disk for 1.7 GB of live data,
because a full rebuild and six month reprocesses each kept their replaced files
reachable. Seven days later the same command frees them, as run 1 showed.
Finance's before/after tags are kept for 10 years whatever expiry does. One
commit (daily_category_activity) hit "stale table metadata"; Iceberg retried it
automatically and it succeeded.

Run 3, before submission (16 December, `maintenance-20261216T002958Z-7f7cf5`,
177 s), after the final full rebuild and month check, with a short retention
chosen on purpose: `python kk.py maintain --retain-days 0 --retain-last 3`.
Two days of rebuilds, reprocesses, drills and tuning runs had left 17.6 GB on
disk for 1.9 GB of live data. The trade-off: rollback and time travel now
reach the last three snapshots of each table and every tagged one (Finance's
`corrections-before/after` and the dated `finance-<day>-before/after` tags), not seven days back. The
scheduled policy stays at 7 days and 10 snapshots.

| all 10 tables | before | after |
|---|---:|---:|
| data files | 157 | 85 |
| snapshots | 177 | 34 |
| files on disk (data + metadata) | 2,356 | 705 |
| bytes on disk | 17.57 GB | 2.28 GB |
| orphan files removed | | 0 (a run at 07:23 on 12 December, just before run 1, removed 33 from events: `maintenance-20261212T072301Z-bdc846.json`) |

Events went from 16.26 GB to 2.11 GB on disk for 1.76 GB live (1.2 times; it
was 9.2 times before this run). The small tables still show 25-127 times, but that is
metadata of a few hundred KB against near-empty data files, not waste worth
acting on. Afterwards the checked Iceberg report
(`python kk.py iceberg-evidence`, `evidence/iceberg/prod/`) passed every check,
including the corrections compared between their tags.

The bench tables (the tuning ladder's `bench_*` namespaces, 1.4 GB) were dropped
with their files after the measurements. Production tables were not touched.

State on 18 December. The 17 December work (three full rebuilds, eight month
runs) came after run 3, and every snapshot it made is younger than 7 days, so
the scheduled policy keeps it all. The regenerated report
(`evidence/iceberg/prod/iceberg_operations.md` §6) shows events at 29.3 GB on
disk for 1.76 GB live (16.6 times), every check passed. That is the cost of a
week of rollback after many full rebuilds, not a fault: each full rebuild keeps a
complete copy for seven days. In daily use (month runs, a full rebuild only to
recover) it stays small; after a burst of rebuilds, a short-retention run as in
run 3 frees it. The volume had 892 GB free on 18 December, so nothing is at risk.

## Caveats

- **A busy or hot laptop changes the answer.** The host is a 15 W laptop CPU
  (i7-10510U), held at 1.8 GHz under load, whose speed follows its temperature.
  A video call or virus scan puts the full rebuild over 20 minutes (1,322-1,614
  s on 16 December), and after hours of back-to-back runs a month can go over 3 minutes (4 of
  13 earlier runs, 144-206 s). Timed runs are taken on a quiet host (§5).
- **Little margin.** The full rebuild meets 20 minutes by 77-88 s, and the
  month by 21-40 s, on a quiet host (§5).
- **Two histories.** Sections 1, 3a-3b, 4, 7 (the part-runs) and maintenance
  runs 1-2 of §8 were measured on an earlier generation of the history of the
  same size and shape; their conclusions carry over, but their absolute
  numbers are from that generation ("Which history each measurement used").
- **3x was run once.** One full 3x rebuild attempt (killed by the memory
  limit); the 3x month runs updated the bench tables of a smaller build, so
  their marts phase is probably faster than a real 3x month would be; host load
  was not logged during them (§7).
- **The larger machine is untested.** The 16-CPU, 24-32 GB machine ADR-001
  recommends at 3x has not been measured.
- **DuckDB is the core build only.** No Iceberg tables, quality gate,
  quarantine, Finance outcome tables or month re-run (§6). One DuckDB laptop run (25 %) ended with exit 137 that the probe
  could not corroborate (§6).
- **Why not under 10 minutes on this machine:** read plus write alone is ~390 s
  before any check (§5).
