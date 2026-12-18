# Post-mortem: two full rebuilds killed for memory in the marts phase

* Date of incident: 2026-12-15, 09:05-09:24 and 15:50-16:09 UTC (two runs)
* Written: 2026-12-15 (same day)
* Author: data engineer. Blameless: this document describes systems and decisions, not people.
* Status: final
* Kind: an unplanned incident, not one of the instructor's drills. It is the
  same failure mode as Drill 1 (a job stopped part-way through writing curated
  tables), so it was handled with the drill's steps.

## Summary

Two full rebuilds (`rebuild-20261215T090507Z-3ac9c1` and
`rebuild-20261215T155055Z-fd051f`) were killed by the kernel when the Spark
container reached its 6 GB memory limit in the marts phase, after about 18
minutes each. Readers never saw any of their data: both had written only to the
`staging` branches, and `main` stayed on the previous good run. The next run
recovered each time. The cause was a Java heap (4 GB) that left too little of
the 6 GB for the memory Java and Python use outside it, with nothing capping
that memory. Capping Java's native memory fixed it in the same container, with
the lab's 4 GB heap kept.

## Impact on Nana's numbers

* **Could a reader see a wrong or half-written result? No.** The killed runs
  committed snapshots to `events`, `order_lines` and `quarantine`, all on
  `staging`. None of those snapshot ids appears in `main`'s history; `main` went
  from the 15:31 publish straight to the 16:56 publish. The marts have no
  snapshot from either run (they were killed before the marts committed).
  Evidence: `evidence/incidents/2026-12-15-oom-kills/table_history.txt`
  (`.snapshots`, `.history`, `.refs`, the queries in runbook §2 step 1).
* Tables, months, duration: none. Readers saw the previous good run throughout.
* Rows: the next successful runs reconciled every raw row (107,933,783 events =
  107,405,412 curated + 528,371 duplicate copies in quarantine; 5,302,360 order
  lines = 5,081,952 + 220,408; unexplained 0).
* Cost: two lost runs (~37 minutes of machine time) and a later-than-planned
  publish. No figure Nana or Adwoa saw was ever wrong.

## Timeline (UTC)

| Time | Event | Source |
|---|---|---|
| 09:05:07 | full rebuild `...090507Z-3ac9c1` started (4 GB heap) | `python kk.py status` |
| 09:20-09:22 | it commits events, order lines and quarantine to `staging` | `table_history.txt` |
| ~09:24 | killed in the marts phase after ~1,115 s, exit 137; the Spark UI dies with it | job log; `memory.events oom_kill 1`; history server app `local-1797325494027` (JVM heap 3,999 MB peak) |
| ~09:25 | detected: the command returned exit 137 and `python kk.py status` showed `NO END RECORD` | runbook §1 |
| 13:36 | re-run (same command) succeeds in 1,776 s, at the 6 GB ceiling throughout | `evidence/runs/prod/rebuild-20261215T133617Z-698049.json` |
| 15:06 | another rebuild succeeds in 1,314 s | `rebuild-20261215T150636Z-70eb9d` |
| 15:50:55 | full rebuild `...155055Z-fd051f` started | `python kk.py status` |
| 16:05-16:07 | it commits events, order lines and quarantine to `staging` | `table_history.txt` |
| ~16:09 | killed in the marts phase after ~1,089 s, exit 137 | `oom_kill 1`; app `local-1797349845076` |
| 16:12-16:30 | investigation: history-server memory metrics show the heap full and ~1.5 GB unaccounted for | runtime report §5 |
| 16:32 | re-run with a 2-second memory sampler and Spark's process-tree metrics: succeeds in 1,476 s, peak 106 MB below the limit; Java 5,478 MB resident, Python 674-704 MB | `evidence/logs/memory_rebuild_2026-12-15.tsv`, `evidence/stages/full-2026-12-15-memory.md` |
| 16 Dec 10:04 | fix: 4 GB heap kept; Java's native memory capped (`spark.driver.extraJavaOptions`: direct 512m, metaspace 256m, code cache 128m); container limits unchanged | `spark-defaults.conf` |
| 16 Dec 10:24, 10:44 | two full rebuilds succeed in 1,204 s and 1,189 s, 0 kills, peak 6,000 of 6,144 MB; published | `evidence/logs/confirm_full_rebuilds_4g_caps_2026-12-16.log`, `evidence/logs/memory_confirm_full_4g_caps_2026-12-16.tsv` |
| 16 Dec 12:38 | the caps alone were not enough: a full rebuild (started 12:18) is killed again in marts (exit 137; Java 5.4 GB resident, Python 0.7 GB); `main` untouched | `evidence/logs/confirm_full_rebuilds_rewrite_2026-12-16.log`, `evidence/logs/memory_confirm_full_rewrite_2026-12-16.tsv` |
| 16 Dec 12:55-13:24 | second fix: `MALLOC_ARENA_MAX=2` for every job (glibc arenas were what kept growing), smaller caps (direct 256m, stacks 512k), and a startup guard that refuses to run unless the live JVM has them | `kk.py`, `spark-defaults.conf`, `src/kloudkart/memory_guards.py` |
| 16 Dec 15:11 | final settings on a quiet host: full rebuild succeeds in 1,147 s, 0 kills, peak 5,616 of 6,144 MB, guard on; published | `evidence/logs/clean_rebuilds_arena_2026-12-16.log` |
| 15 Dec 21:07-21:12 | runbook §1 and §2 followed: state proven from table history, `maintain --skip-compaction --orphan-age-hours 1` | `evidence/incidents/2026-12-15-oom-kills/` |

## Detection

Both kills were found at once, because the command exited 137 in front of the
operator, and `python kk.py status` confirmed them (`NO END RECORD`). Nothing
would have found them for a scheduled run: there is no alert on a missing end
record. The cause took longer: Spark's own metrics only cover the Java heap,
and the heap looked full but within its limit. What found it was measuring the
whole container (cgroup memory) and each process's resident memory, which the
project did not do before this incident.

## Recovery: what the runbook got right and wrong

| Runbook step | Worked as written? | Change made to the runbook |
|---|---|---|
| §1 Did the run finish? | Yes. `NO END RECORD` and the per-table `main`/`staging` view were exactly what was needed. | None |
| §2.1 Prove what readers can see from the table history | Yes. The three queries showed the killed runs' snapshots on `staging` only, never in `main`'s history. | None |
| §2.3 Fix the cause, then re-run the same command | Re-running worked, but the first time the cause was not fixed, so the failure returned at 15:50. | §5 now says how to find the cause of an exit 137 instead of guessing |
| §2.4 `maintain --orphan-age-hours 1` cleans up what the failed run left | **Partly wrong.** It found 0 orphans. A run killed *after* committing leaves committed but unpublished snapshots, not orphans; their files (~1.8 GB per run on events) stay until snapshot expiry (7 days, keeping the last 10). It did drop the stale staging branches. | §2.4 now explains this and gives the targeted expiry for those snapshots |
| §5 "Exit 137 / OOM: another Spark job was running at the same time" | **Wrong.** Only one job ran each time. The cause was memory outside the Java heap. | §5 rewritten with the measured cause and the check |

## Contributing factors

* **The heap was sized as if it were the only big user of memory.** With
  `spark.driver.memory 4g` in a 6 GB container, Java's resident memory reached
  5,478 MB (heap plus ~1.5 GB of native memory: compression buffers, garbage
  collector, threads, direct buffers) and the Python driver up to 704 MB:
  together ~6.2 GB of memory the kernel cannot reclaim. Evidence: the sampler
  file and Spark's process-tree metrics for the 16:32 run.
* **Local mode reserves no overhead.** On a cluster Spark adds a "memory
  overhead" (at least 384 MB, or 10 % of the heap) for exactly this memory. In
  `local` mode nothing does, so the setting has to leave the room itself.
* **The heap never shrinks.** It grows to 4 GB in the events phase (108 M rows)
  and keeps it, so the marts phase starts with at most 2 GB for everything else.
* **The marts phase runs many small jobs at once**, each with its own buffers,
  so native memory peaks there. Whether a run crosses the line depends on how
  they overlap: 3 of 5 runs with the 4 GB heap survived.
* **No measurement of memory outside the heap existed.** The 4g setting had a
  comment saying it "leaves room", which had never been measured.

## What went well

* Write-audit-publish did its job: two hard kills mid-write, and no reader ever
  saw a partial result. Re-running the same command was the whole recovery.
* The run records (`audit.runs`) made the killed runs visible immediately, and
  the table history proved the impact without guesswork.
* The fix was measured before it was trusted, and that is how the first fix
  was found to be incomplete: the caps passed two runs, then a third was
  killed. The allocator limit and the guard were added and measured on three
  more full rebuilds, none killed.

## Follow-up actions

| Action | Type | Owner | Status / change |
|---|---|---|---|
| Bound Java's memory outside the heap, keeping the lab's 4 GB heap, within the same 6 GB container | prevent | data engineer | done: native caps in `spark-defaults.conf`, `MALLOC_ARENA_MAX=2` in `kk.py` |
| Refuse to run if those bounds are not live (a misspelled option is silently ignored by Java) | prevent | data engineer | done: `src/kloudkart/memory_guards.py`, tests in `tests/test_memory_guards.py` |
| Keep a container memory sampler for heavy runs | detect | data engineer | done: `src/bench/mem_sampler.sh`; used for the 16:32 run and the 16 December runs |
| Correct the runbook (§2.4 clean-up, §5 exit 137) and record these lessons | mitigate | data engineer | done: `runbooks/recovery.md` |
| Record the measurements and the fix | mitigate | data engineer | done: runtime report §2 and §5, ADR-001 |
| Remove the killed runs' unpublished snapshots now rather than waiting 7 days | mitigate | data engineer | decided not to. **Overtaken:** maintenance run 3 (16 Dec, `--retain-days 0 --retain-last 3`) expired them (events 15 → 6 snapshots; `evidence/maintenance/prod/maintenance-20261216T002958Z-7f7cf5.json`). The original plan was the normal 7-day expiry (at the first `python kk.py maintain` after 2026-12-22, once they are no longer among each table's 10 most recent snapshots). They are harmless meanwhile (about 4 GB, never readable from `main`, 993 GB free on 15 December) and stay inspectable until then; their ids are recorded in `evidence/incidents/2026-12-15-oom-kills/table_history.txt` |
| Alert on a run with no end record (for scheduled runs) | detect | data engineer | open: no scheduler exists yet; it comes with the live pipeline |
| Keep the host awake during timed runs | prevent (bad evidence) | data engineer | done for this session; one timed run was void because the host slept |
