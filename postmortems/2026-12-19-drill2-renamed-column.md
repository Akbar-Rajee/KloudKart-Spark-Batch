# Post-mortem: drill 2 on the final code, a renamed column in a new export

* Date of incident: 2026-12-19, 02:18-02:20 UTC (planned drill on the dev tables)
* Written: 2026-12-19 (the same day)
* Author: data engineer. Blameless: this document describes systems and decisions, not people.
* Status: final
* Machine: Spark container 4 CPU / 6 GB (4 GB heap), Spark 4.1.2 `local[4]`; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop; 2 % dev copy

## Summary

A new orders export arrived with `discount_ghs` renamed to `discount`. The
rebuild stopped in about 21 s, before reading any data, named the file and the
columns, pointed to runbook §6 and exited with code 65 ("a person must look").
Nothing was published; readers kept seeing the previous figures.

## Impact on Nana's numbers

* None. The published snapshot of all 10 tables was identical before and after
  (`drill2_status_before.log`, `drill2_status_after.log`): `main` never moved.
* Nothing was staged: the run stopped in the source check, before the staging
  branches were opened ("Nothing was written").
* Rows: unchanged, because nothing was written; the next successful build
  reconciled with 0 unexplained (`drill1_status_final.log`).

## Timeline (UTC)

All evidence is in [`evidence/drills/final-check-2026-12-19/`](../evidence/drills/final-check-2026-12-19/README.md).

| Time | Event | Source |
|---|---|---|
| 02:18 | copy `drill_2026-12-19` of the dev data made; one orders export (`export_date=2026-10-02`) rewritten with `discount_ghs` renamed to `discount` | `README.md` of the evidence folder; the file name from `drill2_renamed_rebuild.log` |
| 02:18:33 | `status` before: published snapshots recorded | `drill2_status_before.log` |
| 02:18:43 | rebuild `rebuild-20261219T021843Z-181d34` starts | `evidence/runs/dev/` |
| 02:19:04 | stops ("failed in 21.0s"): `SchemaContractViolation` on `export_date=2026-10-02/part-00000.parquet`, missing column `discount_ghs`, unexpected columns `discount` and `export_date`, "Nothing was written", runbook §6; kk.py exit code 65 | `drill2_renamed_rebuild.log` |
| 02:19:32 | `status` after: published snapshots identical | `drill2_status_after.log` |

## Detection

The run detected itself: the contract check reads each file's footer before any
data and compares its columns and types with the accepted layouts. Time to
detection: the 21 s the run took. New since the 15 December rehearsal: exit
code 65 tells a scheduler not to retry and to call a person.

## Recovery: what the runbook got right and wrong

| Runbook step | Worked as written? | Change made to the runbook |
|---|---|---|
| §6 Changed source column | Yes: the message named the file and both columns and the section to read | none |
| §1 exit codes (new 18 December) | Yes: 65, as the table says | none |

In real use, recovery is a decision, not a command: either the export is wrong
(ask the order system's team to re-send it) or the change is intended (add a
contract in `src/kloudkart/sources.py` mapping `discount` to `discount_ghs`, then
re-run). The drill stopped at that decision, as the runbook says.

## Contributing factors

* The order system can change its export without telling us; nothing upstream
  enforces a contract.
* In the drill itself: the rewritten file also carried an `export_date` column,
  because the script that renamed the column wrote the folder's partition value
  into the file. The check reported it too. It did not change the outcome (the
  missing `discount_ghs` alone stops the run), but the drill tested two changes
  at once, not one. Next time, rewrite only the column under test and confirm
  the file's columns before the run.

## What went well

* The run stopped before reading data, so there was nothing to undo.
* The exit code now says what kind of failure it is.

## Follow-up actions

| Action | Type (prevent / detect / mitigate) | Owner | Status / change |
|---|---|---|---|
| Agree an export contract with the order system's team, with notice before a column changes | prevent | data engineer with the order system's owner | open |
| Repeat on the production tables when the instructor runs the drill, post-mortem within a day | prevent | data engineer | open |
| Drill files: change one column only, and list the file's columns before the run | prevent | data engineer | done 2026-12-19: added to the runbook's "Lessons from drills" |
| Confirm the run published nothing (snapshots before and after) | detect | data engineer | done 2026-12-19: `drill2_status_before.log` = `drill2_status_after.log` |
