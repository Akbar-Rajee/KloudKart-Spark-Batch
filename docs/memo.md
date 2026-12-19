To: Nana Adjei  
From: Data engineering  
Date: 19 December 2026  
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
- Black Friday 2025 was 3 times an ordinary Friday (GHS 21.6 million more).
  Deeper discounts did not buy bigger jumps: about 33 times at 10 % off, about
  10 times at 30-40 % off.
- In all, promotions brought in about GHS 280 million more than ordinary days,
  for about GHS 120 million in discounts; the following day is typically 5 %
  below ordinary.
- These figures leave out one reseller account. Its bulk orders are real
  revenue (35 %) but do not respond to promotions, and would distort 71 of 73
  figures.

## Cluster: not needed

The whole history rebuilds on one ordinary machine in about 19 minutes against
a target of 20, when nothing else runs on it (22 to 27 minutes during a video
call). One month re-runs in under 3 minutes, with no margin after hours of
heavy use.

Two cheaper tools fall short on the same machine: the analyst's script fails at
3 % of the data; the second matches our figures today (about 13 minutes) but
runs out of memory at three times the volume and lacks our checks.

At three times today's volume this machine misses both targets (measured: a
month takes 5-7 minutes, the rebuild runs out of memory). The answer then is one
machine with four times the processors and memory, not a cluster.

## What corrections changed

Finance: 1,852 of 1,859 corrections applied, before and after kept for audit.
Two were repeats; five could not be matched (below). Only one promotion moved
by more than 5 points (FS2603A, +2,920 % to +2,741 %). Net revenue fell GHS 1.5
million over two years.

Ours mattered more: a one-hour clock error on 1.27 million app order lines
(47 promotions); November 2025 exported twice (GHS 65 million, 7 promotions);
repeated shopper activity in February 2026. The old top 10 shares one promotion
with the corrected one. Every record set aside is kept with its reason.

## How far to trust each figure

Each promotion carries a grade. 61 are firm: plan the next season on those. 7
are provisional (65-78 % of their revenue still in open orders, including Black
Friday 2024); 5 are weak (December, too few ordinary days to compare); 1
(FS2601A) cannot be measured.

## What we could not verify

Returns after the last export are not in the data. Five Finance corrections
match no order (Finance to check). Each lift is an estimate against similar
ordinary days, not a held-out test.
