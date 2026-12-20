# Improvement beyond the brief: a lift range and a trust grade for every promotion

## The problem it solves

`marts.promo_performance` gives Nana one number per promotion: the retail lift.
One number reads as settled, and several of them are not, for three reasons.

Revenue is still moving. 7 of the 74 promotions have more than a
quarter of their in-window revenue in orders that are still `pending` at export
time. When those orders are delivered, cancelled or returned, the lift changes.
The re-export of November 2025 showed how much: 31,199 lines changed status
between two exports of the same month ([data_findings.md](data_findings.md),
F-08).

"Normal" is a guess. A lift compares this window with the same clock window on
comparable ordinary days ([data findings](data_findings.md), "How lift is measured").
5 promotions have fewer than four such days (holiday seasons, back-to-back
promotions), and 1 has none at all, so their lift is either fragile or
undefined.

Normal days disagree. Even with ten comparable days, an ordinary Tuesday
evening swings. A lift of 3x against a baseline that itself swings by half is
not the same evidence as 3x against a steady one.

Without a flag, the only defence is a reader who has read how lift is measured and the
findings. Nana will not, and neither will the live pipeline that reads
these tables to decide what to watch live.

## What I built

Four columns on `marts.promo_performance`. Migration M005 adds them to the
existing table without a rebuild (`src/kloudkart/migrations.py`), and
`marts.grade_promotions` (`src/kloudkart/marts.py`) recomputes them on every
build.

| column | meaning |
|---|---|
| `retail_net_lift_low`, `retail_net_lift_high` | 95 % range of the retail lift from the spread of the comparable days: baseline mean ± t·sd/√n (Student t, n = comparable days). `_high` is empty when the baseline could be zero. |
| `confidence` | `firm`: four or more comparable days, the range is above zero, at most a quarter of the revenue pending. `provisional`: the lift is clear but more than a quarter of the revenue is still pending. `weak`: fewer than four comparable days, or the range includes no effect. `not_measurable`: no comparable day. |
| `confidence_reasons` | every caveat that applies, in plain words, including those that do not lower the grade (Finance corrections in the window, the bulk buyer's share of revenue). |

All four use built-in Spark functions over the 74-row table. Nothing touches
the events or order lines. The test is
`test_grade_separates_firm_provisional_weak_and_unmeasurable` in
`tests/test_marts.py`.

### What it shows on the real history

Migration M005 ran on the production tables on 2026-12-12 (run
`migrate-20261212T105030Z-1952cb`, recorded in `lake.audit.schema_migrations`),
and every build since recomputes the grades. The figures below are from the
published rebuild `rebuild-20261215T150636Z-70eb9d`.

| grade | promotions | what it means for Nana |
|---|---:|---|
| firm | 61 | use the figure |
| provisional | 7 | the lift is clearly positive, but 65 to 78 % of the window's revenue is still pending. For example, FS2606C (Appliances) reads +2,691 % today, range +2,430 % to +3,012 %, and will move as orders settle. Black Friday 2024 is one of them (70 % pending). |
| weak | 5 | FS2412A, FS2412B, FS2512A, FS2512B, FS2512C: the December peak leaves only 2 or 3 comparable days. FS2512A's range is +793 % to +1,771 %: "large", but not a number to budget on. |
| not_measurable | 1 | FS2601A: an early-January promotion with no comparable ordinary day. Any lift quoted for it is invented. |

For the firm promotions the range is narrow (median high/low ratio 1.23), so
the headline figure can be used as it stands. The grade is what moves the other
13 out of the ranking Nana would otherwise read top to bottom.

```sql
SELECT promo_code, promo_name, retail_net_lift, retail_net_lift_low,
       retail_net_lift_high, confidence, confidence_reasons
FROM lake.marts.promo_performance
ORDER BY confidence = 'firm' DESC, retail_net_lift DESC;
```

In a notebook, wrap it as `q(""" ... """)` without the final `;` (see
[querying.md](querying.md)).

## What it is worth to Kloud Kart

The reader is Nana Adjei. For Nana, the memo can say "these N promotions are firm; these are provisional
until the pending orders settle; these cannot be measured", and the table says
the same thing row by row. A budget decision taken on a provisional figure
becomes a known risk instead of a hidden one.

For Adwoa, `WHERE confidence = 'firm'` is the honest default for any ranking,
and the reasons column answers "why is this one excluded?" without a trip to
the engineer.

For the live pipeline, the columns are a machine-readable contract. The live pipeline
can treat `provisional` promotions as "re-score after the next export" and
ignore `not_measurable` ones when it learns what a normal hour looks like.

## What it cost

The cost is under a second per build, four nullable columns and one migration.
The grade's thresholds are named constants at the top of
`src/kloudkart/marts.py`, each with a short explanation, so Finance can argue
with them in one place.
