To: Nana Adjei  
From: Data engineering  
Date: 15 December 2026  
Re: What two years of promotions actually did, and whether we need a cluster

In short: every promotion we can measure raised sales while it ran, usually by
a lot. Deeper discounts did not buy bigger jumps; the smallest discounts did
best. You do not need to pay for a cluster today. Finance's corrections barely
move the promotion figures. Other problems in the raw data moved them much
more, and those are fixed. 13 of the 74 promotions carry a caveat, and the
table says which ones and why.

## What the promotions did

This covers October 2024 to September 2026, ordinary shoppers only (see the
last point below).

- 73 of the 74 promotions can be compared with ordinary days: the same weekday,
  the same hours, the same season, within five weeks. All 73 sold more than
  ordinary days do. A typical flash sale took about 13 times an ordinary day's
  revenue for those hours. The weakest was 2.4 times (a phones sale in July
  2025), the strongest 96 times (a groceries sale in March 2025).
- Groceries respond most (a typical flash sale about 36 times ordinary), then
  Fashion (about 15 times) and Appliances (about 13 times). Phones respond
  least (about 5 times), and the 14 weakest flash sales are all phones
  sales.
- Black Friday is different. It covers the whole site for a whole day, so the
  multiple is smaller (3 times in 2025), but the money is large: GHS 21.6
  million above an ordinary Friday in 2025.
- Bigger discounts did not produce bigger jumps. Sales at 10 % off rose about
  33 times; at 30 % and 40 % off, about 10 times. Part of this is which
  categories got which discounts, but there is no sign that deeper cuts pay
  for themselves.
- Across the 73, promotions brought in about GHS 280 million more than
  ordinary days would have. The discounts given in those windows cost about
  GHS 120 million, and some of that went to shoppers who would have bought
  anyway.
- Some of the gain is borrowed from the next day. In the 24 hours after a
  promotion, sales are typically 5 % below ordinary (46 of 73 promotions). That
  is small next to the jump itself.
- One reseller account buys in bulk (10 or more of an item per line) at random
  times. Its orders are real revenue (35 % of all revenue), but they are not a
  response to promotions. Counting them would distort 71 of the 73 figures, so
  the headline figures leave that account out.

## Cluster: not needed

The whole two-year history rebuilds on one ordinary machine in about 18 and a
half minutes, against a target of 20. That is inside the target with little to
spare, and only when nothing else is running on the machine: during a video
call the same rebuild took 22 to 23 minutes. The machine also ran short of
memory on some earlier runs, with nothing published and nothing lost. We
changed how its memory is shared out (same machine, same limits) and added a
check that refuses to start if that protection is missing; no run since has
run out of memory. One month
re-runs in about 2 minutes 45 seconds without touching the others, which meets
its 3-minute target in a typical run; after hours of heavy use the same laptop takes
up to 3 minutes 26 seconds, so there is no margin. We tried two cheaper approaches on the same machine.
Neither finished, even on a small fraction of the data: one fails as the data
grows, the other fails on the sheer number of export files. The approach we
use splits the work into small pieces, so it has neither problem. One cheaper
option is still untested: the second approach after first merging the
thousands of small export files into a few large ones. We will test it before
any spending decision.

At three times today's volume, the same machine would need roughly 45 to 55
minutes for a full rebuild and 4 to 8 minutes for a month, missing both
targets. Even then, the first step is one larger machine with about four times
the processors, not a cluster: the work runs on it unchanged. We should
re-test when volume doubles, before buying anything.

## What Finance's corrections changed

1,852 of the 1,859 corrections were applied, and each line records why and
when it was raised. We keep the before and after versions, so an auditor can
see both. Two rows were exact repeats. Five refer to orders that appear in no
export, and Finance needs to look at those. Only one promotion moved by more
than 5 points: the March 2026 appliances flash sale (FS2603A), from +2,920 % to
+2,741 %. In total the corrections took GHS 1.5 million off two years of net
revenue.

The bigger corrections were ours:

- A one-hour clock error on app orders (1.27 million lines) was moving sales
  into the wrong hour. It shifted 47 promotions' figures.
- November 2025 was exported twice. Counting it twice would add GHS 65 million
  to promotion windows and distort 7 promotions.
- Some shopper activity was sent twice in February 2026, which would have
  overstated one groceries sale's shopper numbers.
- The old report ranked promotions by raw revenue, with no comparison against
  ordinary days and with the reseller included. Its top 10 shares only 1
  promotion with the corrected top 10.

Nothing was deleted to get there: every record we set aside (repeats, older
copies) is kept with the reason, so every figure can be traced back to the
original exports.

## What we could not verify

- 7 promotions are provisional. Between 65 % and 78 % of their revenue is
  still in orders not yet delivered, cancelled or returned, so their figures
  will move. Black Friday 2024 is one of them.
- 5 promotions are weak (December 2024 and December 2025). There were only two
  or three comparable ordinary days, so "ordinary" is uncertain.
- 1 promotion cannot be measured (FS2601A): no comparable ordinary day exists.
- Returns made after the last export date are not in the data.
- The five corrections for unknown orders stay open until Finance identifies
  them.

Each promotion's figure now comes with a likely range and a grade (firm,
provisional, weak, cannot be measured) that states the reason. 61 promotions
are firm, and those are the ones to plan the next season on.
