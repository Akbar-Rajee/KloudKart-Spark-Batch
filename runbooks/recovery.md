# Runbook: batch pipeline recovery

For whoever is on call when a Kloud Kart history job fails. You do not need to
know how the pipeline works inside. Every command runs from the project root on
the host, and `python kk.py` runs the job inside the Spark container. It works
the same on Windows, macOS and Linux.

Jobs never write to what readers see. Every write goes to a `staging` branch of
each table, and readers (Adwoa, the dashboards, the live pipeline) read `main`.
`main` moves only at the very end of a run, after the row reconciliation and the
quality checks pass. **A run that died part-way has not changed anything anyone
can see, and re-running the same command is the recovery.**

| Situation | Go to |
|---|---|
| Did last night's run finish? | [1](#1-did-the-run-finish) |
| A run failed or was killed | [2](#2-recover-from-a-failed-run) |
| One month needs re-processing | [3](#3-re-run-one-month-safely) |
| Published numbers are wrong: go back | [4](#4-roll-a-table-back-to-a-known-good-version) |
| A run refuses to start | [5](#5-a-run-refuses-to-start) |
| A run stopped with "schema contract violation" | [6](#6-new-export-with-a-changed-column) |

Before anything, check that the containers are up (`python kk.py ps`) and that the
lake disk has at least 12 GB free (`docker compose exec spark df -h /home/jovyan/lake`).
A run refuses to start below 12 GB and cancels itself below 5 GB.

---

## 1. Did the run finish?

```bash
python kk.py status
```

Read the first table, Last runs:

| `outcome` | Meaning | Action |
|---|---|---|
| `succeeded` | Finished and published. | None. |
| `failed` | Stopped with an error; `message` says which. Nothing was published if it failed before `publish`. | [Section 2](#2-recover-from-a-failed-run) |
| `NO END RECORD: killed or still running` | The process died without writing its end record (killed, OOM, host reboot), or it is still running. | Check `docker exec kloudkart-spark-1 pgrep -af spark-submit`. If nothing is running, treat it as failed. |
| `NO END RECORD, BUT PUBLISHED: main moved, then the job stopped` | `main` moved on every table (the run wrote its `published` row), then the process died before its end record, for example while creating the audit tags. The data is live and passed every check. | Nothing to recover for readers. Check the tags (`python kk.py status`, third table); a missing `finance-*` tag can be re-created by re-running the same command. |

A `succeeded` run whose `message` starts with `published, but N audit tag(s) were
not created` published normally; only the listed tags are missing (the run's
evidence file lists them under `facts.tag_errors`). Re-running the same command
creates them.

The exit code of `python kk.py <job>` says what to do next, so a scheduler can
act on it without reading the log:

| Exit code | Meaning | Action |
|---|---|---|
| 0 | Succeeded. | None. |
| 75 | Retry later: another run holds the lock, or the disk is too full to start or filled during the run. Nothing was published. | Retry after the other run ends or after freeing disk ([section 5](#5-a-run-refuses-to-start)). Safe to retry automatically. |
| 65 | Needs a person: a data-quality check, the reconciliation, a schema contract or a verify-month comparison failed, or migrations are pending before `verify-month`; or a rollback named a run, tag or snapshot that does not exist (`InputNotFound`). Nothing was published. | Do not retry automatically: the same data fails the same way. Read the message, then [section 2](#2-recover-from-a-failed-run), [6](#6-new-export-with-a-changed-column), or run `python kk.py migrate`. |
| 1 | Anything else (a Spark or code error). The traceback is printed above the `FAILED` line. | [Section 2](#2-recover-from-a-failed-run). |
| 137 | Killed by the kernel (out of memory). | [Section 5](#5-a-run-refuses-to-start), the exit 137 row. |

Then the second table, Published (main) and staging, one row per table. After a
successful run `main` and `staging` point at the same snapshot (`in sync`), or
there is no staging branch because maintenance tidied it. A table marked
`STAGING AHEAD` holds an unpublished run: data readers never saw.

Evidence for any run is in `evidence/runs/prod/<run_id>.json` (phase timings,
facts, Spark settings, what was published) and, in the lake, in `audit.runs`,
`audit.reconciliation` and `audit.dq_results`.

## 2. Recover from a failed run

**Choose the smallest recovery first.** Times measured on the lab laptop
(4 CPU / 6 GB container), quiet host:

| What was killed | What readers see | Smallest correct recovery | Time |
|---|---|---|---|
| any run, before `publish` | the previous good run, unchanged (prove it with step 1) | nothing has to be re-run for readers; re-run only to get the new data in | 0 min |
| a one-month run (`kk.py month`) | unchanged | `python kk.py month YYYY-MM` | ~3 min (median 164 s) |
| a full rebuild (`kk.py rebuild`) | unchanged | `python kk.py rebuild` | ~19 min (median 1,118.1 s, 19 Dec) |
| any run, during `publish` | some tables new, some old (step 2) | re-run the same command, or roll back ([section 4](#4-roll-a-table-back-to-a-known-good-version)) | as above |

The full rebuild meets its 20-minute target only when the laptop is otherwise
idle: with a video call or a virus scan running, the same rebuild took 22 to
27 minutes (runtime report §5). Before a timed re-run, close calls and heavy
apps and keep the laptop awake; `python kk.py status` shows the phase times
afterwards.

**Why a killed rebuild starts again rather than resuming.** A resume would
have to trust whatever the killed process left on the staging branches,
possibly a half-written table, and proving it complete costs a scan of the
same data the restart reads. Readers never see a killed run's output (the
first row above), and the restart is within the 20-minute target, so a
restart is the safer recovery for the same wait. When the history grows past
that target, the fix is the permanent "raw landed" table
([runtime report](../docs/runtime_report.md) §3d), which makes the expensive scan incremental. Resuming a
killed run would not be needed then.

1. Find out what readers can see. In the normal case the second table of
   `python kk.py status` shows every table's `main` still on the previous good
   run's snapshot. The drill asks you to prove it from the table's own history:

   ```sql
   -- SQL shell: python kk.py shell, then spark-sql
   -- (in a notebook: one statement per q(""" ... """) call, see docs/querying.md)
   SELECT made_current_at, snapshot_id, is_current_ancestor
     FROM lake.curated.events.history ORDER BY made_current_at DESC LIMIT 5;
   SELECT committed_at, snapshot_id, operation, summary['kk.run_id'] AS run
     FROM lake.curated.events.snapshots ORDER BY committed_at DESC LIMIT 5;
   SELECT name, type, snapshot_id FROM lake.curated.events.refs;
   ```

   If the killed run got as far as committing a snapshot, that snapshot carries
   its `run` id and only `staging` references it; `main` points at the previous
   run's snapshot. (In `history`, a successful run shows only its last snapshot:
   publishing fast-forwards `main` past the run's intermediate snapshots, which
   readers never saw either. `python kk.py iceberg-evidence` §2 marks every
   snapshot as an ancestor of `main` and whether it was ever visible.) An Iceberg commit is all-or-nothing, so there is no such thing
   as a half-written snapshot. Files written before the kill and never committed
   are invisible orphans.

2. The exception is a run killed during `publish`. Publishing fast-forwards the
   tables one after another (curated first, marts last). Just before the first
   one, the run writes a `publishing` row to `audit.runs` with the snapshot it
   is about to publish for every table. If `python kk.py status` shows
   "NO END RECORD, STOPPED WHILE PUBLISHING", some tables may be on the new
   run and others on the old (the per-table list shows which are "in sync").
   A killed run writes no evidence file, so `status` is the place to look. Either re-run (step 3, which republishes everything) or roll
   every table back to the last good run
   ([section 4](#4-roll-a-table-back-to-a-known-good-version)).

3. Fix the cause, then re-run the same command. The `message` in
   `python kk.py status` names the cause (a failed check names the check and the
   numbers). A full rebuild (`python kk.py rebuild`) and a single month
   (`python kk.py month YYYY-MM`) both re-open staging from `main`, discarding
   whatever the failed run left there.

4. Clean up what the failed run left behind: files on disk that no snapshot
   references, and the stale staging branch.

   ```bash
   python kk.py maintain --skip-compaction --orphan-age-hours 1
   ```

   This is safe while nothing else runs. Maintenance takes the same lock as the
   builds, so it can never mistake a live write for an orphan. Iceberg's own
   procedure refuses ages under 24 h for that reason, so the job uses the Action
   API instead: the lock gives the guarantee the 24 h rule exists to provide. A
   staging branch is dropped only if it is already published. An unpublished one
   is kept for the post-mortem, and the next build replaces it.

   What this does **not** remove: if the run was killed *after* it committed a
   table to `staging` (step 1 shows a snapshot with its run id), that
   snapshot's files are not orphans. Nothing reads them (no branch points at the
   snapshot once the next build re-opens staging), but they stay on disk until
   snapshot expiry, 7 days later (about 1.9 GB per killed full rebuild, ~1.8 GB of it in events).
   `maintain` reports `files_removed: 0` in that case, which is correct. To free
   the space now, after the post-mortem has recorded the snapshot ids (this
   deletes them for good):

   ```sql
   -- one call per table that has a snapshot from the killed run (step 1)
   CALL lake.system.expire_snapshots(table => 'lake.curated.events',
                                     snapshot_ids => ARRAY(<snapshot_id>));
   ```

   Never pass a snapshot that `main`'s history contains.

   A killed JVM also leaves its scratch folders (shuffle and spill files) in the
   container's `/tmp`: `blockmgr-*` and `spark-*`. That is gigabytes after a
   kill late in a rebuild, and it counts against the disk the next build's
   free-space guard checks. Remove them once nothing Spark-related runs
   (the command refuses while any Spark JVM, a build or a notebook session,
   is up):

   ```bash
   python kk.py clean-scratch
   ```

5. Confirm with `python kk.py status` (the new run says `succeeded`) and
   `python kk.py status --reconciliation` (every raw row accounted for,
   `unexplained = 0`).

## 3. Re-run one month safely

```bash
python kk.py month 2025-11           # reprocess November 2025 only (target: < 3 min)
python kk.py verify-month 2025-11    # optional: proves other months are untouched
```

The month job reads only the export folders that can contain that month's rows:
its own arrival folders plus the 10 days after month end, for late arrivals. It
replaces only that month in the curated tables, re-applies Finance corrections,
rebuilds that month of the hourly mart and the (tiny) promotion tables, and
publishes through the same reconciliation and checks as a full rebuild.

It is safe to repeat. Running it twice produces the same tables, and the verify
job proves this by comparing before and after row by row. **Do not run two jobs
at once:** the second waits for the lock and then fails with a message naming the
holder.

## 4. Roll a table back to a known-good version

Roll back to a run, not to an arbitrary snapshot. The marts are computed from
the curated tables, and every successful run recorded the exact snapshot it
published for each table, all checked together.

```bash
python kk.py status                                # pick the last good run_id
python kk.py rollback --to-run <run_id> --dry-run  # shows current -> target per table
python kk.py rollback --to-run <run_id>
```

To undo Finance's corrections (they are tagged when applied):

```bash
python kk.py rollback --tag corrections-before --tables order_lines
# also available: finance-<raised_on>-before / -after, corrections-after
```

Then re-run the marts so the promotion figures match: `python kk.py month YYYY-MM`
for any month rebuilds the promotion tables whole. A rollback rewrites no data and
deletes nothing. Roll forward the same way with a later run id.

Limits: maintenance expires snapshots older than 7 days (keeping the last 10).
An expired snapshot cannot be restored, and the dry run shows it as `MISSING`.
Tagged snapshots are kept 10 years.

## 5. A run refuses to start

| Message | Cause | Action |
|---|---|---|
| `another pipeline run holds .../kk-pipeline-prod.lock` | A job is running (or a shell holds the lock). | Wait. `python kk.py status` shows which run. The kernel releases the lock when the holder dies, so a stale lock is impossible. |
| `only N GB free on the lake/temp disk; a run needs at least 12 GB to start` | Disk. | `python kk.py maintain` (compaction and expiry free old files); remove scratch scale copies under the data volume; `docker builder prune`. **Never delete anything under `data/history`: the raw exports are evidence.** |
| `docker compose up` / `python kk.py up` fails: `Bind for 127.0.0.1:4040 failed: port is already allocated` | Another Spark container holds the Spark UI port, usually the streaming lab's (Lab 5B uses 4040 too). | Stop that one (`docker compose stop` in its folder), or set `SPARK_UI_PORT` to a free port in `.env`. If a container was left half-started, recreate it: `docker compose up -d --force-recreate spark` (data and the lake are in volumes, so nothing is lost). |
| `free disk fell below 5 GB, all Spark jobs were cancelled; main is unchanged` | The disk filled during the run. | Same as above, then re-run. Nothing was published. |
| `the marts do not reconcile with the curated tables` | A mart total differs from the curated tables (the message lists each measure, expected and found). The curated tables passed their own checks; the fault is in the mart build. | Nothing was published. Do not re-run until the mart code is fixed: the check is exact, so a re-run fails the same way. A difference of exactly 2x usually means a sum that included the `ALL` row. |
| Exit 137 / `OOM`, or `NO END RECORD` with nothing running | The kernel killed the job at the container's 6 GB limit (`docker compose exec spark grep oom_kill /sys/fs/cgroup/memory.events` counts the kills since the container started). | Check first that only one job was running. If it was alone, the Java heap leaves too little of the 6 GB for the memory outside it (native buffers, garbage collector, the Python driver: ~2 GB measured). Check that the job was started with `python kk.py` (it sets `MALLOC_ARENA_MAX=2`) and that `spark.driver.extraJavaOptions` in `spark-defaults.conf` still caps Java's native memory (direct 256m, metaspace 256m, code cache 128m, stacks 512k) with the 4g heap; the startup guard checks both and stops with `memory guards not in force` if one is missing. Never raise the container limit to make a measurement pass. To see where memory goes, run `src/bench/mem_sampler.sh` during the job (instructions at the top of the file). Then re-run. See `postmortems/2026-12-15-rebuild-oom-kills.md`. |

## 6. New export with a changed column

The pipeline checks every export file's columns and types against a known
contract before reading any data. A file that matches no contract stops the run
with `SchemaContractViolation`, which lists every offending file and the exact
column differences. Nothing is published.

1. **Do not edit, move or delete the file: exports are evidence.**
2. Decide with the data owner whether the change is legitimate.
3. If it is, add a new contract version in `src/kloudkart/sources.py` with the
   mapping to the curated columns, add a test in `tests/` (the contract tests are
   in `tests/test_sources.py`), then re-run.
4. If it is not, the export system must re-send. Until then the run keeps
   stopping loudly, which is the intended behaviour.

## Lessons from drills

Updated after each post-mortem in `postmortems/`.

**2026-12-19, both drills again on the final code** (dev tables; evidence in
`evidence/drills/final-check-2026-12-19/`): the renamed column stopped the run
before any data was read, with exit code 65; a rebuild SIGKILLed 30 s into the
events phase left every published table on its previous snapshot, `status`
showed `NO END RECORD`, and the re-run recovered in 154.5 s with 0 unexplained.
Lesson: time a fault on the run's own phase marker (`-> events`) and confirm it
landed; the first kill was timed on a log line near the end and hit a finished run.
Lesson: a drill file must change one thing. The renamed-column file also carried
an `export_date` column (the rewrite wrote the folder's partition value into
it); before a schema drill, list the file's columns (`pyarrow.parquet.read_schema`)
and check that only the column under test differs.
Clean-up (§2.4) was run after the post-mortems: `python kk.py clean-scratch`
removed 1,207 MB of Spark scratch left by the day's killed runs
(`evidence/drills/final-check-2026-12-19/cleanup_scratch.log`). The data copy
`drill_2026-12-19` is kept: it holds copies of records, and nothing holding
records is deleted without the data owner's agreement.

**2026-12-15, rehearsal of both drills on the dev tables** (planned; evidence in
`evidence/drills/rehearsal-2026-12-15/`):

* Drill 2, column renamed (`discount_ghs` became `discount` in a new export
  beside the history): stopped in 13 s, before reading any data, naming the
  file, the missing and the unexpected column, and §6. Main was untouched.
* Drill 2, column re-typed (same name, decimal became double, the change that
  would silently produce wrong totals): stopped the same way ("column
  'discount_ghs' is double, expected decimal128(12, 2)").
* Drill 1, rebuild SIGKILLed 30 s into the events phase: §1 showed `NO END
  RECORD` and nothing running. §2.1 showed `main` on the previous snapshot of
  every table, with readers seeing the previous 2,147,381 events. The run had
  staged only the two reference tables (`STAGING AHEAD`). It had written no
  event data files yet, so there were no orphans. The re-run (§2.3) succeeded,
  and the reconciliation matched before and after.
* What the runbook got wrong: (1) it did not cover Spark's scratch folders. The
  kills of the day had left 629 MB in `/tmp`, which nothing removes, hence
  `python kk.py clean-scratch` in §2.4. (2) §2.5's `status --reconciliation`
  showed an empty table after the clean-up, because it reported on the latest
  run, which was the maintenance job. It now reports the last successful
  build.

**2026-12-15, two full rebuilds killed for memory** (unplanned; the same failure
as Drill 1, [post-mortem](../postmortems/2026-12-15-rebuild-oom-kills.md)):

* §1 and §2.1 worked exactly as written: `NO END RECORD`, and the table
  history proved that readers never saw the killed runs' snapshots.
* Re-running without fixing the cause brought the failure back six hours later.
  An exit 137 needs its cause found (§5), not just a re-run.
* §2.4 did not clean up what a run killed after a commit leaves: committed,
  unpublished snapshots, which only expiry removes. §2.4 now says so and gives
  the targeted expiry.
* §5 blamed concurrent jobs for exit 137. The measured cause was memory
  outside the Java heap; §5 now gives the check and the setting.
* Timed runs need the host awake: one test run's time was void because the
  machine slept for three hours in the middle of it.
