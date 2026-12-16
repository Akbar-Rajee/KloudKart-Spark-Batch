# Post-mortem: <one-line description>

* Date of incident: YYYY-MM-DD, HH:MM-HH:MM UTC
* Written: YYYY-MM-DD (within a day of the incident)
* Author: <name>. Blameless: this document describes systems and decisions, not people.
* Status: draft | final

## Summary

Two or three sentences: what happened, what Nana's numbers looked like during
it, and how it ended.

## Impact on Nana's numbers

* Could a reader (Adwoa, the dashboards, the live pipeline) see a wrong or
  half-written result? Prove it from the tables' own history:
  `SELECT * FROM lake.<table>.history` / `.snapshots` / `.refs`.
* Which tables, which months, for how long?
* Rows: `python kk.py status --reconciliation` before and after (raw =
  curated + duplicates + quarantined, unexplained = 0).

## Timeline (UTC)

| Time | Event | Source |
|---|---|---|
| | run started (`run_id`) | `python kk.py status`, `evidence/runs/` |
| | failure / interruption | job log, Spark UI |
| | detected by | alert, `python kk.py status`, a person |
| | recovery started (runbook section) | [runbooks/recovery.md](../runbooks/recovery.md) |
| | recovered; checks passed | `python kk.py status`, `python kk.py status --reconciliation` |
| | clean-up done | `python kk.py maintain` output |

## Detection

How we found out, how long it took, and what would have found it sooner.

## Recovery: what the runbook got right and wrong

| Runbook step | Worked as written? | Change made to the runbook |
|---|---|---|
| | | |

## Contributing factors

Conditions that made the incident possible or worse (no single root cause, no
blame). Give the evidence for each.

## What went well

## Follow-up actions

| Action | Type (prevent / detect / mitigate) | Owner | Status / change |
|---|---|---|---|
| | | | |
