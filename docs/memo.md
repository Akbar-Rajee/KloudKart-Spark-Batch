To: Nana Adjei  
From: Data engineering  
Date: 18 December 2026  
Re: What two years of promotions actually did, and whether we need a cluster

In short: every promotion we can measure raised sales while it ran, usually by
a lot, and the smallest discounts did best. You do not need a cluster today.
Finance's corrections barely move the figures; other problems in the raw data
moved them much more, and those are fixed.

## What the promotions did (October 2024 to September 2026)

- 73 of 74 promotions can be compared with ordinary days (same weekday, hours
  and season, within five weeks). All 73 sold more. A typical flash sale took
  about 13 times an ordinary day's revenue for those hours: 2.4 times at the
  weakest (phones, July 2025), 96 times at the strongest (groceries, March 2025).
- Groceries respond most (about 36 times), then Fashion (15) and Appliances
  (13). Phones respond least (5); the 14 weakest flash sales are all phones.
- Black Friday 2025 was 3 times an ordinary Friday, GHS 21.6 million above it.
- Deeper discounts did not buy bigger jumps: about 33 times at 10 % off, about
  10 times at 30-40 % off.
- In all, promotions brought in about GHS 280 million more than ordinary days,
  for about GHS 120 million in discounts. The next 24 hours are typically 5 %
  below ordinary: small next to the jump.
- These figures leave out one reseller account. Its bulk orders are real
  revenue (35 %) but do not respond to promotions, and would distort 71 of 73
  figures.

## Cluster: not needed

The whole history rebuilds on one ordinary machine in about 19 minutes against
a target of 20, only when nothing else runs on it (22 to 27 minutes during a
video call or virus scan). One month re-runs in about 2 minutes 45 seconds
against 3, with no margin after hours of heavy use.

We tested two cheaper tools on the same machine. The analyst's script fails at
3 % of the data. The second fails on the raw files, but after merging them into
a few hundred, it produced the same figures as ours in about 13 minutes. At
three times today's volume it ran out of memory, and it lacks our checks and
the one-month re-run, so we keep the current approach.

At three times today's volume we expect about 45 to 55 minutes for a rebuild
and 4 to 8 for a month: both targets missed. Even then the first step is one
larger machine with four times the processors, not a cluster; the work runs on
it unchanged. We will re-test when volume doubles, before buying anything.

## What corrections changed

Finance: 1,852 of 1,859 corrections applied, before and after kept for audit.
Two were repeats; five name orders in no export, for Finance to check. Only one
promotion moved by more than 5 points (FS2603A, +2,920 % to +2,741 %). Net
revenue fell GHS 1.5 million over two years.

Ours mattered more: a one-hour clock error on 1.27 million app order lines
(47 promotions affected); November 2025 exported twice (GHS 65 million, 7
promotions); repeated shopper activity in February 2026. The old report's top
10, by raw revenue with the reseller included, shares one promotion with the
corrected top 10. Nothing was deleted: every record set aside is kept with its
reason.

## How far to trust each figure

Each promotion carries a grade. 61 are firm: plan the next season on those. 7
are provisional (65-78 % of their revenue still in open orders, including Black
Friday 2024); 5 are weak (December, too few ordinary days to compare); 1
(FS2601A) cannot be measured. Returns after the last export are not in the
data.
