# A real 3x run, 19 December 2026

Box: Spark container 4 CPU / 6 GB (4 GB heap), Spark 4.1.2 `local[4]`; host
i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2). Nothing else
running: the Streaming lab's containers were stopped.

## How the 3x data was made

The supplied generator's `--scale` stops at 2.0, so `src/bench/replicate_history.py`
writes a stored copy of the history three times over: every Parquet file kept as
it is, plus two copies with `#1` / `#2` appended to `event_id`, `session_id` and
`order_id` (corrections follow their order). Duplicates inside one copy stay
duplicates; between copies there are none. Written in 256 s (6.1 GB, against 2.1 GB for the history):
323,801,349 clickstream rows, 15,907,080 order rows, 5,577 corrections.

The method was proven first on the 2 % dev copy (`dev_x3_rebuild_validation.log`):
curated events 6,442,143 = 3 x 2,147,381, orders duplicates 13,206 = 3 x 4,402,
booked net GHS 720,539,821.86 = 3 x 240,179,940.62 exactly, 0 unexplained.

## Results (`x3_run.log`)

| run | result | time | 1x on the same box | ratio |
|---|---|---:|---:|---:|
| full rebuild `rebuild-20261219T092100Z-b46e79` | **killed by the container's memory limit** (exit 137, Docker `OOMKilled=true`) about 6 minutes into `order_lines` | events phase alone 3,937.8 s (65.6 min) | events phase 780.7-808.8 s, whole rebuild 1,118.1 s median | events 4.9x |
| month 2025-11, run 1 | succeeded, 0 unexplained | 310.2 s | 140.4-158.5 s | ~2.1x |
| month 2025-11, run 2 | succeeded | 432.9 s (marts 168.6 s, against 28-30 s in runs 1 and 3) | | |
| month 2025-11, run 3 | succeeded | 318.7 s | | |

Month phases at 3x: events 140.5 / 146.1 / 160.2 s, order lines 47.2-59.6 s.
Month reconciliation (run 3): orders raw 1,322,448 = curated 661,224 + 661,224
duplicate copies quarantined; clickstream 14,021,628 = 14,021,628; unexplained 0.

## Limits of this run, stated plainly

* The rebuild never published, so the month runs replaced 2025-11 inside the
  bench tables of the earlier 3x dev build. Their source reads (events, order
  lines) are true 3x; their marts phase ran over smaller other months and is
  probably faster than a real 3x month. The 5,571 "corrections needing
  follow-up" warning in run 3 has the same cause: Finance's corrections name
  orders of other months that these tables do not hold.
* One rebuild attempt: whether more memory (or fewer cores sharing it) would
  have let it finish is not tested here.
* Nothing was lost: the killed run published nothing (write-audit-publish), and
  every record set aside is in the quarantine tables.
