# ADR-005: How a promotion's effect is measured

| | |
|---|---|
| **Status** | Accepted, 2026-12-12 |
| **Decision** | **A promotion's lift is its window's revenue against the same clock window on comparable ordinary days.** Same weekday, within ±5 weeks, same season, no promotion; the bulk buyer is left out of the headline, and \|z\| < 2 is reported as no detectable effect. |
| **Evidence** | `evidence/findings/prod/impact_by_promo.csv`; [data findings](../docs/data_findings.md) |
| **Measured on** | Not a performance decision. Figures from the full two-year Cohort-1 history (107,933,783 events, 5,302,360 order lines) |
| **Related** | `src/kloudkart/marts.py`, `marts.promo_performance`, `marts.promo_baseline_days`, [memo.md](../docs/memo.md) |

## Context

Nana wants, per promotion, views, cart adds, purchases, orders and revenue net
of discount inside its window, "compared with the same window on comparable
ordinary days, so the lift is visible, not assumed". Every word of that needs
a definition, and each definition moves the answer:

* Orders per day grow 73 % over the two years (2,797 to 4,845), while
  ordinary-day retail revenue stays flat (quarterly means within ±12 %, no
  trend). December 1-24 runs about 1.47x and January 1-10 about 0.76x (daily
  series, [data_findings.md](../docs/data_findings.md) F-14). A naive "average day"
  baseline credits promotions with seasonality, and would credit them with
  growth in any measure that does grow.
* Weekdays differ by up to ~33 % (Saturday high, Sunday low).
* One reseller account places ~0.4 % of orders but 35 % of net revenue
  (median 110 units per line, F-11). Its orders land at random hours. One
  landing in a two-hour window, or on a baseline day, swings that window's
  revenue by more than the promotion itself.
* 10.6 % of order lines were still "pending" in the last export (F-10).

## Decision

1. Window: `[starts_at, ends_at)` from marketing's calendar, local time
   (= UTC). Category promotions count only that category's events and order
   lines; Black Friday (`ALL`) counts everything. Orders are placed by their
   corrected timestamp (gateway clock fix, F-03). That fix moves every app
   order (~43 % of orders) of Mar 2025 - Apr 2026 back by an hour, which can
   carry it across a window edge.
2. Comparable ordinary days (`promo_baseline_days`): same weekday as the
   promotion, within +-5 weeks, inside the history, in the same season
   (Dec 1-24 / Jan 1-10 / normal), with no promotion of any kind that day,
   and not a dark day. Symmetric weeks cancel any linear trend. The
   baseline is the mean over those days of the same clock window. The days
   used are stored so anyone can check them.
3. Revenue net of discount = gross - discount for delivered and pending
   lines. Cancelled lines never count. Returned lines are shown separately
   (`returned_net_ghs`). Pending is counted because it is booked revenue that
   mostly delivers: the November re-export shows 90 % of pending lines became
   delivered, 6 % cancelled, 4 % returned. Its share is reported per promotion
   (`pending_share`) so it can be discounted.
4. Headline lift excludes bulk buyers (`retail_net_lift`): customers whose
   median line quantity is >= 10 (one account). Totals including them are
   kept (`net_lift`). Their revenue is real, but a flash sale does not cause
   their timing.
5. Pull-forward check: net revenue in the 24 h after the window against the
   same 24 h on baseline days (`next_24h_net_ghs`), so a sale that only moves
   tomorrow's purchases into tonight is visible.
6. Noise: `retail_net_z` is incremental retail revenue in baseline standard
   deviations. |z| < 2 is reported as "no detectable effect", not as a small
   lift.

## Evidence

From the full two-year Cohort-1 history (107,933,783 events, 5,302,360 order lines) ([data findings](../docs/data_findings.md)):

* 73 of the 74 promotions have comparable ordinary days, so every lift is
  measured against real days, which are stored in `marts.promo_baseline_days`.
* Every promotion beat its ordinary days: the smallest retail lift is +144 %
  (FS2507A).
* Leaving the bulk buyer in would move 71 of 73 promotions' lifts by 5 points
  or more (mean 352 points), which is why the headline excludes them.
* Each promotion's lift, z-score and the effect of each data problem on it are
  in `evidence/findings/prod/impact_by_promo.csv`.

## Alternatives rejected

| Alternative | Why not | Cost if wrong |
|---|---|---|
| Analyst script's approach: in-window totals, no baseline | Shows volume, not lift; can't separate the sale from an ordinary Tuesday evening | Marketing's claim accepted by construction |
| Same window the week before only | One day of noise; a reseller order on it flips the sign | Lift sign wrong for single promotions |
| Whole-day comparison | Dilutes a 2-hour effect into 24 h; hides pull-forward inside the day | Under-states lift and hides cannibalisation |
| Regression / synthetic control | Better in principle, opaque to Nana and Finance, more assumptions | Harder to audit than it is more accurate at this sample size |
| Treat pending as cancelled / drop pending | Throws away ~11 % of the latest month's revenue that mostly delivers | Penalises recent promotions |

## Consequences

* Every promotion row can be reproduced by hand from `hourly_activity` and
  the listed baseline days.
* The measure is a comparison, not an experiment. Anything else that differs
  on promotion days (marketing pushes, payday) is attributed to the
  promotion. The memo states this as a limit.
* Promotions near the edges of the history have fewer baseline days (the
  minimum observed is reported in `baseline_days`).
