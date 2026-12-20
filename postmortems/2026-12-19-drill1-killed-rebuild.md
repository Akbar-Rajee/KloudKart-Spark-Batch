# Post-mortem: drill 1 on the final code, a rebuild killed mid-write

* Date of incident: 2026-12-19, 02:19-02:28 UTC (planned drill on the dev tables)
* Written: 2026-12-19 (the same day)
* Author: data engineer. Blameless: this document describes systems and decisions, not people.
* Status: final
* Machine: Spark container 4 CPU / 6 GB (4 GB heap), Spark 4.1.2 `local[4]`; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop; 2 % dev copy

## Summary

A full rebuild of the dev tables was killed with SIGKILL 30 s into its events
phase. Every published table stayed on its previous snapshot, `status` showed
`NO END RECORD`, and the same command run again recovered in 154.5 s with 0
unexplained rows. A first attempt missed its moment (below) and was repeated.

## Impact on Nana's numbers

* None. The published snapshot of all 10 tables was the same before the kill and
  after it (`drill1_status_before.log`, `drill1_status_after_kill.log`): readers
  saw the previous figures, never a half-written state.
* Rows: the re-run reconciled: curated 2,147,381 events = mart 2,147,381; orders
  4,402 duplicates removed = 4,402 in the quarantine; 0 unexplained
  (`drill1_rerun.log`, `drill1_status_final.log`).

## Timeline (UTC)

All evidence is in [`evidence/drills/final-check-2026-12-19/`](../evidence/drills/final-check-2026-12-19/README.md).

| Time | Event | Source |
|---|---|---|
| 02:19:58 | attempt 1: rebuild `rebuild-20261219T021958Z-0c6c58` starts | `drill1_attempt1_kill_too_late.log` |
| 02:22:22 | it finishes and publishes (143.9 s); the kill at 02:22:23 finds nothing to kill | `drill1_attempt1_kill_time.txt` |
| 02:23:20 | `status` before attempt 2 | `drill1_status_before.log` |
| 02:23:30 | attempt 2: rebuild `rebuild-20261219T022330Z-eafd62` starts | `drill1_killed_rebuild.log` |
| 02:24:21 | SIGKILL to the Spark JVM, 30 s after `-> events`; kk.py exit code 137 | `drill1_kill_time.txt` |
| 02:24:44 | detected: `status` shows `NO END RECORD: killed or still running`; published snapshots unchanged | `drill1_status_after_kill.log` |
| 02:25:02 | recovery (runbook §2.3): the same rebuild again | `drill1_rerun.log` |
| 02:27:37 | succeeded in 154.5 s, marts reconciled, 10 tables published | `drill1_rerun.log` |
| 02:28:09 | `status --reconciliation`: 0 unexplained | `drill1_status_final.log` |

## Detection

Found by the first runbook step (`python kk.py status`), 23 s after the kill. As
on 15 December, nothing runs that check on a schedule, so a killed night run
would be found only when someone looks.

## Recovery: what the runbook got right and wrong

| Runbook step | Worked as written? | Change made to the runbook |
|---|---|---|
| §1 Did the run finish? | Yes: `NO END RECORD`; exit code 137 | none |
| §2.1 What state remained? | Yes: published snapshots unchanged | none |
| §2.3 Re-run | Yes: 154.5 s, reconciled | none |
| §2.4 Clean up | Yes, run later the same day (21:04 UTC): `python kk.py clean-scratch` removed 1,207 MB of Spark scratch in `/tmp`, from this kill and the 3x run's (`cleanup_scratch.log`; /tmp 1,204 → 4 MB). The data copy `drill_2026-12-19` is kept on purpose: it holds copies of records | the clean-up note in "Lessons from drills" |
| Drill practice | No: the first kill was timed on a log line near the end of the run and hit a finished run | "Lessons from drills" now says to time a fault on the run's own phase marker (`-> events`) and confirm it landed |

## Contributing factors

* The first kill was triggered by a text search for "events" in the log, which
  also matched a quality-check line printed at the end of the run. On the small
  dev copy the whole run takes about 2.5 minutes, so the mistake meant the kill
  came after the publish.

## What went well

* Write-audit-publish held again on the final code: a kill mid-write left
  nothing a reader could see, and recovery was "run the same command again".
* The failed attempt was caught by checking the evidence (exit code 0, a
  succeeded run) instead of assuming the kill had worked; it is kept as found.

## Follow-up actions

| Action | Type (prevent / detect / mitigate) | Owner | Status / change |
|---|---|---|---|
| Time drill faults on the run's phase marker and confirm the exit code | prevent | data engineer | done 2026-12-19 (runbook "Lessons from drills") |
| Clean up what the kill left (§2.4) | mitigate | data engineer | done 2026-12-19 21:04 UTC: 1,207 MB removed (`cleanup_scratch.log`) |
| Run `status` on a schedule and alert on a failed or unfinished night run | detect | data engineer | open (README, known limitations) |
| Repeat on the production tables when the instructor runs the drill, post-mortem within a day | prevent | data engineer | open |
