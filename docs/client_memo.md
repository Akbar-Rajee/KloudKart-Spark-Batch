# Memo to Nana

**From:** Akbar Rajee, data engineering
**Date:** 19 December 2026
**Subject:** What the promotions did, and whether we need a cluster

## What I found

Every promotion we can measure (October 2024 to September 2026) raised sales,
mostly by a lot, and the smallest discounts did best.

- All 73 comparable promotions sold more than similar ordinary days. A typical
  flash sale took 13 times an ordinary day's revenue for those hours.
- Groceries respond most (about 36 times), then Fashion (15) and Appliances
  (13). Phones respond least (5); the 14 weakest flash sales are all phones.
- Black Friday 2025 was 3 times an ordinary Friday (GHS 21.6 million more).
  Deeper discounts did not buy bigger jumps: about 33 times at 10 % off,
  10 times at 30-40 %.
- In all, promotions brought in about GHS 280 million more than ordinary days,
  for about GHS 120 million in discounts; the following day is typically 5 %
  below ordinary.
- One reseller's bulk orders (35 % of revenue) are left out: real, but they
  ignore promotions and would distort 71 of 73 figures.

Finance: 1,852 of 1,859 corrections applied, before and after kept; two were
repeats, five match no order (Finance to check). Net revenue fell GHS 1.5
million over two years; only FS2603A moved by more than 5 points. Raw data
problems mattered more, and are fixed: a one-hour clock error on 1.27 million
app order lines, November 2025 exported twice (GHS 65 million), repeated
shopper activity. The old top 10 shares one promotion with the corrected one.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Promotion results against ordinary days | Met | `docs/data_findings.md` |
| Finance's corrections, before and after kept | Met | `docs/data_findings.md` |
| Full history rebuilt in under 20 minutes | Partly (19 min, quiet machine) | `docs/runtime_report.md` |
| One month re-run in under 3 minutes | Met | `docs/runtime_report.md` |
| Whether you need a cluster | Met | `decisions/ADR-001-distributed-processing.md` |
| Extra: a trust grade per promotion | Met | `docs/improvement.md` |

## What I recommend

- **No cluster.** On one ordinary machine (4 processors, 6 GB memory) a month
  re-runs in under 3 minutes. Cheaper options fall short: the analyst's script fails at 3 % of the data; another
  matches our figures today (about 13 minutes) but fails at three times the
  volume and lacks our checks.
- **At three times today's volume** this machine misses both targets (a month
  takes 5-7 minutes). Then buy one machine with four times the processors and
  memory, not a cluster, and test it first.
- **Plan the next season on the 61 firm figures.**

## What I could not stand behind

- 7 figures are provisional (65-78 % of revenue still in open orders, including
  Black Friday 2024); 5 are weak (December, too few ordinary days); 1 (FS2601A)
  cannot be measured.
- Returns after the last export are not in the data.
- Each lift is a comparison with ordinary days, not a held-out test.
- At three times the volume the full rebuild ran out of memory on this machine
  (one attempt). The larger machine is untested.
