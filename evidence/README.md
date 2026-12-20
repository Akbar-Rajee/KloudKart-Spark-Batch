# Evidence

Every file here was written by the run it describes (logs, run records,
Spark history server reports, table metadata). The documents quote these
numbers; this index says where each claim's proof lives.

| Folder | What it proves | Quoted in |
|---|---|---|
| `generator/` | The history and the scale copies were generated for the cohort, with their row and file counts | `docs/data_findings.md` |
| `findings/` | The data diagnosis: every defect measured on the raw exports, and what each would do to the promotion figures | `docs/data_findings.md` |
| `baseline/` | The single-machine alternatives actually run: Pandas ladder (largest scale survived, peak memory), DuckDB ladder on the raw files, and DuckDB on merged files (the merge records `compaction_*.json`, 18 December) | `docs/runtime_report.md` §1, §6; ADR-001 |
| `runs/` | One record per pipeline run (`prod`, `dev`, `bench`): phases, timings, facts, settings, what was published | runtime report §2, §5 |
| `stages/` | Spark history server reports per run: stages, tasks, shuffle, spill, skew; `x3-full-rebuild-killed-2026-12-19` is the killed 3x run (stages up to the kill) | runtime report §2, §3, §7; ADR-004 |
| `tuning/` | Before/after tuning runs, one setting at a time | runtime report §3 |
| `layout/` | File layout experiments: files, bytes scanned, runtime | runtime report §4; ADR-002 |
| `skew/`, `scale/` | Hot-product skew test; events phase and key scan at 3x the volume; `scale/full_x3_2026-12-19/`: a full 3x rebuild (killed by the memory limit) and three 3x month runs on a stored 3x copy | ADR-004; ADR-001, runtime report §7 |
| `verify/` | One-month reprocess identical to the full rebuild, other months' files untouched | runtime report §5 |
| `maintenance/` | Compaction, snapshot expiry and orphan clean-up, measured before and after per table | runtime report §8 |
| `iceberg/` | Checked report of the Iceberg operations: history, schema and partition evolution, corrections by time travel (`iceberg_operations.md`, regenerated 18 December on the final tables); M006 replayed on a copy with both partition specs side by side (`partition_evolution.md`) | ADR-002, ADR-003 |
| `incidents/` | Table history and clean-up output of the out-of-memory kills of 15 December | `postmortems/2026-12-15-rebuild-oom-kills.md` |
| `drills/` | Rehearsal of both incident drills on the dev tables (15 Dec), repeated on the final code (`final-check-2026-12-19/`, 19 Dec) | `runbooks/recovery.md` (lessons); `postmortems/` (one per drill) |
| `logs/` | Raw console output of the runs above | wherever the run is quoted |
| `logs/validation_2026-12-18.txt` | Read-only validation on the final tables (18 Dec, evening): quality checks, row reconciliation per source and month (0 unexplained; every removed duplicate kept in the quarantine), 49 unit tests passed | this table |
| `logs/hardening_2026-12-18.txt` | Second robustness review (18-19 Dec): 61 tests, exit codes checked live, both months verified IDENTICAL, three full rebuilds and six month runs of the final code with per-phase times, reconciliation and quarantine counts | `docs/runtime_report.md` §5 |
| `logs/hygiene_review_2026-12-20.md` | The grader's sloppiness findings (20 Dec): each one fixed or kept with its reason, the wider sweep, and the tests and runs that prove it | - |
