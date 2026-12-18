# Post-mortem: rehearsal of both drills (changed column, killed write)

* Date of incident: 2026-12-15, 22:41-22:52 UTC (planned rehearsal on the dev tables)
* Written: 2026-12-18, three days after the rehearsal. The rule is one day; the
  lessons went into the runbook the same night, but this write-up was missed
  until the requirements audit of 2026-12-18.
* Author: data engineer. Blameless: this document describes systems and decisions, not people.
* Status: final

## Summary

Both drills were rehearsed on the 2 % development copy before the instructor's
surprise drills. A new export with a renamed column, and one with a re-typed
column, each stopped the rebuild before anything was written, naming the file
and the column. A rebuild killed 30 s into its events phase left every
published table on its previous snapshot, and the re-run recovered in 138 s.
Readers saw the previous, correct figures throughout.

## Impact on Nana's numbers

* None. These were the dev tables, and in both drills `main` never moved.
* Drill 2: `drill2_status_after.log` shows the last published build unchanged
  after the three stopped runs; nothing was staged (`Nothing was written`).
* Drill 1: the table history (`drill1_step2_history.txt`) shows `main` on
  snapshot `776257950635096665`, written at 21:39 by the last good run, and 0
  data files written after the killed run started. A reader saw the previous
  2,147,381 events, never a half-written state.
* Rows: the re-run's reconciliation matched (`marts_reconcile_with_curated`:
  curated 2,147,381 events = mart 2,147,381), as before the drill.

## Timeline (UTC)

All evidence is in `evidence/drills/rehearsal-2026-12-15/`.

| Time | Event | Source |
|---|---|---|
| 22:41:46 | a first rebuild against the drill data stops with `SchemaContractViolation` (15.9 s) | `drill1_step1_status.log`, run list |
| 22:42:32 | Drill 2, renamed column (`discount_ghs` became `discount`): stops in 13.0 s, naming the file, the missing and the unexpected column, and runbook §6 | `drill2_renamed_rebuild.log` |
| 22:43:09 | Drill 2, re-typed column (decimal became double): stops in 14.8 s the same way | `drill2_retyped_rebuild.log` |
| 22:43:33 | `status`: published tables unchanged | `drill2_status_after.log` |
| 22:44:35 | Drill 1: rebuild `rebuild-20261215T224435Z-0f39ad` starts | `drill1_killed_rebuild.log` |
| 22:45:25 | SIGKILL to the Spark JVM, 30 s into the events phase; exit 137 | same |
| 22:45:35 | detected: `status` shows `NO END RECORD: killed or still running`; `pgrep` finds nothing running | `drill1_step1_status.log`, `drill1_step1_pgrep.txt` |
| ~22:46 | table history checked (§2.1): `main` on the previous snapshot, no new data files | `drill1_step2_history.txt` |
| 22:47:33 | re-run (§2.3) starts; succeeds in 137.7 s, marts reconciled, 10 tables published | `drill1_step3_rerun.log` |
| 22:50:09 | clean-up: maintenance (49 s) and 629 MB of Spark scratch removed from `/tmp` | `drill1_step4_maintain.log`, `drill1_step4_clean_scratch.txt` |
| 22:51:47 | final `status`: last build succeeded, reconciliation clean | `drill1_step5_status.log` |

## Detection

* Drill 2 detected itself: the contract check reads file footers before any
  data and stops the run with a message that names the file, the column and
  the runbook section. Time to detection: the 13-15 s the run took.
* Drill 1 was found by the first runbook step (`python kk.py status`), 10 s
  after the kill. In real use nothing runs that check on a schedule, so a
  killed night run would be found only when someone looks (follow-up 3).

## Recovery: what the runbook got right and wrong

| Runbook step | Worked as written? | Change made to the runbook |
|---|---|---|
| §1 Did the run finish? | Yes: `NO END RECORD` and nothing running | none |
| §2.1 What state remained? | Yes: table history proved `main` was untouched | none |
| §2.3 Re-run | Yes: 138 s, reconciled | none |
| §2.4 Clean up | No: it did not cover Spark's scratch folders; the day's kills had left 629 MB in `/tmp`, which nothing removes | `python kk.py clean-scratch` added to §2.4 |
| §2.5 Confirm with `status --reconciliation` | No: after clean-up it showed an empty table, because it reported on the latest run, which was the maintenance job | it now reports the last successful build |
| §6 Changed source column | Yes: the error message pointed straight to it | none |

## Contributing factors

* Killed runs cannot clean up after themselves: Spark's scratch space in `/tmp`
  is removed only on a clean exit (629 MB after the day's kills).
* The status command treated "latest run" and "latest build" as the same thing,
  which they stop being once maintenance runs after a build.
* The rehearsal used the 2 % copy, so the timings (138 s re-run) say nothing
  about the full history; the full-history equivalent is the unplanned
  memory-kill incident of the same day
  ([post-mortem](2026-12-15-rebuild-oom-kills.md)).

## What went well

* Both changed-column cases stopped before any data was read, with a message a
  person on call can act on.
* Write-audit-publish did its job: a run killed mid-write left nothing a reader
  could see, and recovery was "run the same command again".
* Every step left a log in `evidence/drills/rehearsal-2026-12-15/`, so this
  timeline is rebuilt from records, not memory.

## Follow-up actions

| Action | Type (prevent / detect / mitigate) | Owner | Status / change |
|---|---|---|---|
| `clean-scratch` command, in runbook §2.4 | mitigate | data engineer | done 2026-12-15 (`kk.py`) |
| `status --reconciliation` reports the last successful build | detect | data engineer | done 2026-12-15 |
| Run `status` on a schedule and alert on a failed or unfinished night run | detect | data engineer | open: nothing schedules runs or checks today (README, known limitations) |
| Repeat both drills when the instructor runs them, on the production tables, and write their post-mortems within a day | prevent | data engineer | open |
