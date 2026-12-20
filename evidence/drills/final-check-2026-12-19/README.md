# Both drills again on the final code (19 December, dev tables)

The checklist's final read-through asks for a killed run and a broken source
column on a dev copy, with the code as it will be handed in (after the second
robustness review). Spark 4.1.2 `local[4]`, container 4 CPU / 6 GB; 2 % dev copy.

| Drill | What was done | Result | Files |
|---|---|---|---|
| 2: broken column | copy of `dev` in `drill_2026-12-19`, `discount_ghs` renamed to `discount` in one orders export | stopped before reading data: `SchemaContractViolation`, naming the file, the missing and the unexpected column, and runbook §6; "Nothing was written"; **exit code 65** (needs a person); published snapshots of all 10 tables identical before and after | `drill2_*` |
| 1: killed run | dev rebuild, SIGKILL to the Spark JVM 30 s into the events phase | exit 137; `status` shows `NO END RECORD: killed or still running`; published snapshots of all 10 tables unchanged | `drill1_status_before.log`, `drill1_killed_rebuild.log`, `drill1_kill_time.txt`, `drill1_status_after_kill.log` |
| 1: recovery | the same rebuild re-run (runbook §2.3) | succeeded in 154.5 s; curated 2,147,381 events = mart 2,147,381 (as in the 15 December rehearsal); reconciliation 0 unexplained, orders 4,402 duplicates removed = 4,402 in the quarantine | `drill1_rerun.log`, `drill1_status_final.log` |

**First attempt at drill 1, kept as found** (`drill1_attempt1_*`): the kill was
timed on the wrong log line (a quality-check line that mentions events, near
the end of the run). On the small dev copy the rebuild had already finished and
published (143.9 s, exit 0), so the kill hit nothing. The drill was repeated,
triggered on the run's own phase marker (`-> events`).

The killed run left 607 MB of Spark scratch in the container's `/tmp`, as
runbook §2.4 says it would. It was removed later the same day with
`python kk.py clean-scratch`, together with the 3x run's scratch: 1,207 MB in
all (`cleanup_scratch.log`). The copy `drill_2026-12-19` is kept in the data
folder on purpose: it holds copies of records.
