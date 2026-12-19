# Data findings: two years of Kloud Kart exports

Cohort `Cohort-1`, history 2024-10-01 to 2026-09-30, generated into
`/home/jovyan/data/history` (generator v2026.09): 9,233 clickstream files
(2.05 GB), 25 order exports, the product catalogue, 74 promotions and
Finance's list of 1,859 corrections.

Every number here comes from a job in this project, run on this history inside
the pinned Spark container on 15 December 2026:

| Evidence | Produced by | What it holds |
|---|---|---|
| `evidence/findings/prod/profile.json` | `python kk.py profile` (`src/kloudkart/jobs/profile.py`) | the diagnosis queries over the raw exports, one section per finding |
| `evidence/findings/prod/impact.json`, `impact_by_promo.csv` | `python kk.py impact` (`src/kloudkart/jobs/impact.py`) | each problem put back into the corrected history, one at a time, with every promotion's lift recomputed |
| `audit.reconciliation`, `audit.dq_results` | every build | row reconciliation, the quality gate and the mart reconciliation (`marts_reconcile_with_curated`), per run |
| `curated.quarantine` | every build | every raw row that is not in the curated tables, with its reason (rejected rows and removed duplicate copies) |
| `evidence/runs/prod/rebuild-20261215T150636Z-70eb9d.json` | the published full rebuild | the row counts and outcomes quoted below |

## How "danger to the decision" is measured

Nana's decision is which promotions to run again. The figure that decides it
is the retail revenue lift: revenue in a promotion's window, divided by the
mean of the same clock window on comparable ordinary days (same weekday, five
weeks either side, same season, no promotion, not a dark day), minus one. The
one reseller account is set aside (ADR-005, [decisions/ADR-005-measuring-lift.md](../decisions/ADR-005-measuring-lift.md)).

`python kk.py impact` starts from the corrected history and reintroduces one
problem at a time, recomputing every promotion's lift against the same
baseline days. A problem is dangerous if it moves many promotions' lifts,
moves them a lot, or reorders them. 73 of the 74 promotions have comparable
days. One early-January promotion has none (see "What could not be verified").

One result frames everything below. Every promotion's revenue rose well above
its ordinary days: the smallest retail lift is +144 % (FS2507A, a phones flash
sale), the two Black Fridays are +191 % and +196 %, and flash sales run up to
+9,524 %. No data problem flips a promotion from "worked" to "did not work".
What the problems change is how much each one worked, and so which ones look
best, which is exactly what Nana is choosing on. The analyst's script, with
every problem present at once, shares only 1 of its top 10 promotions with the
corrected top 10.

## Ranked findings

| Rank | ID | Problem | Promotions whose lift moves ≥ 5 points | Mean move | In-window revenue if uncaught |
|---:|---|---|---:|---:|---:|
| 1 | F-11 | One reseller account = 35.4 % of all revenue | 71 of 73 | 352 pts | +174.3 M GHS (+52 %) |
| 2 | F-03 | App orders stamped one hour late for 14 months | 47 of 73 | 256 pts | −29.1 M GHS (−9 %) |
| 3 | F-14 | Revenue is seasonal and weekday-shaped; the analyst has no baseline | (ranking) | | top-10 overlap 1 of 10 |
| 4 | F-08 | November 2025 exported twice | 7 of 73 | 59 pts | +64.9 M GHS (+19 %) |
| 5 | F-01 | Event names changed with the platform | 44 of 74 show zero views | | conversion undefined |
| 6 | F-10 | 10.6 % of lines still "pending"; ~70 % in a month's last week | 7 promotions > 50 % pending | | up to ~10 % may yet reverse |
| 7 | F-09 | Finance's corrections: app discounts missing, plus bad rows | 1 of 73 | 179 pts on FS2603A | −0.90 M GHS |
| 8 | F-04 | 528,371 events re-sent | 0 (revenue) | | FS2602B funnel +4,857 purchase events |
| 9 | F-05 | Customer ids became text (`C` + 7 digits) | (enables F-11) | | |
| 10 | F-02 | Price units and the anonymous marker changed | 0 (revenue) | | |
| 11 | F-07 | Late arrivals cross month boundaries | 0 (full rebuild) | | month reprocess only |
| 12 | F-13 | Two dark days with no orders | baseline only | | |
| 13 | F-15 | 8,847 micro-batch files | 0 | | speed only |

"Points" are percentage points of lift: a lift of +3,839 % that becomes
+6,432 % has moved 2,593 points. Lifts are large because a two-hour flash sale
is compared with the same two hours of an ordinary day.

---

### F-11 One reseller account dominates revenue (rank 1)

Customer `100001` placed 34,932 order lines totalling 3.84 M units and 4.40 bn
GHS: 35.4 % of all net revenue in the history, from 0.4 % of orders. Its median
line is 110 units; every other customer's median is 1, and no other customer
has a single line above 14 units.

Detected by `profile.json → top_customers_by_net_revenue` and the median line
quantity per customer (`bulk_buyers` in src/kloudkart/marts.py, threshold ≥ 10).

If uncaught: its orders arrive a few a day at random hours, each worth hundreds
of ordinary orders. One landing inside a two-hour window, or on one of that
window's baseline days, swings the lift more than the promotion does. Put back
in, it moves 71 of 73 promotions' lifts by 5 points or more (mean 352 points),
in both directions: FS2504A rises from +3,839 % to +6,432 % and FS2604B falls
from +3,705 % to +1,949 %. It is a third of both Black Fridays' revenue (34 %),
and 46 % of FS2606C's.

Handled: kept as real revenue (it is) and reported separately. Every mart row
carries `bulk_orders` and `bulk_net_ghs`. Promotion lift is headlined without
the account (`retail_net_lift`) and also given with it (`net_lift`). The rule,
median line quantity ≥ 10, selects exactly this account.

### F-03 Payment gateway clock: app orders an hour late (rank 2)

From 2025-03-01 to 2026-04-30, every app order's `order_ts` is one hour later
than the purchase it records: 1,270,424 lines in 722,209 orders. Web and
WhatsApp are unaffected, and so are app orders before and after the window.

Detected because every order has purchase events. The order follows its last
purchase event by 5–59 s on every channel and month, except app orders in this
window, where the gap is 3,605–3,659 s (`profile.json →
order_minus_purchase_event_seconds_by_month_channel`). After the fix the gate
check `order_ts_within_2_min_of_purchase_event` passes for every order.

If uncaught: two-hour flash windows lose the app orders of their first hour and
gain the hour after the sale. 47 promotions' lifts move ≥ 5 points (mean 256
points), in-window revenue falls 29.1 M GHS (9 %), and FS2503B, the strongest
promotion, reads +6,997 % instead of +9,524 %.

Handled: `orders.read_orders` (`src/kloudkart/orders.py`) subtracts 3,600 s
from app orders whose recorded date, less an hour, falls in the window. The
recorded value is kept in `order_ts_recorded` and the shift in
`ts_correction_seconds`. The boundary hour is ambiguous: an order recorded
2026-05-01 00:30 could be a late-evening order from the last broken day or a
just-after-midnight order from the first fixed day. 83 app orders were
recorded in that hour. Their own purchase events settle them: 32 were placed
just after midnight and keep their recorded time (the rule alone would have
moved them wrongly, `profile.json → offset_after_correction_outside_5_to_60s`),
the rest are moved back (`resolve_skew_boundary`, test
`test_boundary_hour_is_settled_by_purchase_events`).

### F-14 Seasons and weekdays: the analyst has no baseline (rank 3)

Ordinary-day retail revenue (no promotion, not dark), from
`marts.daily_category_activity` (the `ALL` row of each day):

| | days | mean retail revenue / day |
|---|---:|---:|
| normal season | 592 | 9.45 M GHS |
| 1–24 December | 43 | 13.93 M GHS (+47 %) |
| 1–10 January | 19 | 7.22 M GHS (−24 %) |
| Sunday … Saturday (normal season) | | 8.15 M … 10.87 M GHS (Sat +33 % over Sun) |
| by quarter, Q4 2024 → Q3 2026 (normal season) | | 8.94 → 8.92 M GHS (peak 10.94 M in Q3 2025) |

Orders per day grew 73 % over the two years (2,797 a day in October 2024,
4,845 in September 2026), but ordinary-day retail revenue did not: the
quarterly means move within ±12 % with no trend.

If uncaught: the analyst reports raw revenue inside each window, so long,
site-wide and December windows win by construction. Ranked by window revenue,
its top 10 shares 1 promotion (FS2511B) with the top 10 by lift, and Black
Friday 2025 (lift +196 %, among the three smallest of all) comes first.

Handled: the baseline is the same weekday, ±5 weeks (so it follows any trend),
same season, excluding promotion and dark days. The days used for each
promotion are in `marts.promo_baseline_days`.

### F-08 November 2025 exported twice (rank 4)

The order system re-exported November 2025 on 2026-01-05: 220,408 lines that
were already in the 2025-12-02 export. No money field differs, but 31,199
statuses moved on (pending → delivered 28,207, → cancelled 1,891, → returned
1,101). 9.6 % of lines that were pending ended cancelled or returned.

Detected because `(order_id, line_no)` is unique within an export but not
across exports (`profile.json → order_line_copies`,
`reexport_status_transitions`).

If uncaught: November's revenue counts twice, which hits Black Friday 2025, the
three November flash sales, and the October promotions whose baseline days
fall in November. 7 promotions' lifts move ≥ 5 points: FS2511B rises from
+3,984 % to +5,101 %, and FS2510A falls from +3,786 % to +2,786 % because its
November baseline days double. Windows gain +64.9 M GHS.

Handled: one row per `(order_id, line_no)`, the latest export wins
(`orders.split_copies`, which also returns the older copies, so each row is in exactly one of
the two; ties inside one export file are broken by a hash of the whole row), and
`export_copies` keeps the count. The 220,408
older copies are not thrown away: each is in `curated.quarantine` with reason
`superseded_by_later_export` and the export that replaced it. Reconciled:
5,302,360 raw lines = 5,081,952 curated + 220,408 superseded copies (all
220,408 in the quarantine).

### F-01 Event names changed with the platform (rank 5)

The old storefront (to 2025-07-12) writes `page_view` and `cart_add`; the new
platform (from 2025-07-13) writes `view` and `add_to_cart`. `purchase`,
`search` and `wishlist` are unchanged.

Detected by `profile.json → event_types_by_platform`, with a contract per
platform (`src/kloudkart/sources.py`).

If uncaught: any funnel that counts `page_view` sees zero views for all 44
promotions on the new platform (of 74) and divides purchases by zero. The
analyst's `view_to_buy` is empty for every promotion since July 2025. Revenue
is unaffected, since it comes from orders.

Handled: one vocabulary (`view`, `cart_add`, …) with the original kept in
`source_event_type`. An unknown event type is quarantined, never dropped. The
gate check `views_share_of_events` (warn) would collapse if the vocabulary
changed again.

### F-10 Pending statuses (rank 6)

536,749 lines (10.6 %, 1,344 M GHS) are still `pending` in the last export that
covers them. The share is ~0.6 % on the first day of a month and 69–70 % on
its last six days, because each month is exported on the 2nd of the next,
before late orders are delivered.

Effect: pending revenue is booked (most of it will deliver), but 9.6 % of
pending lines that were later re-exported ended cancelled or returned (F-08).
Seven promotions held in the last week of a month have between 65 % and 78 %
of their window revenue pending, so their figures may still fall by up to
~10 %.

Handled: counted as booked. Every mart row carries `pending_net_ghs`, every
promotion its `pending_share`, and every order line `status_is_final`. The memo
([memo.md](memo.md)) lists the seven as provisional.

### F-09 Finance's corrections (rank 7)

1,859 rows. 1,854 say "promo discount not recorded on app orders" for FS2603A:
app orders in that flash sale were exported with a zero discount, covering
1,852 distinct lines and 1,509,318.92 GHS of discount, all inside the sale's
two hours. Two rows are exact duplicates (KK-2920741/1, KK-2925767/2). Five
rows ("customer complaint refund", 947 GHS) name order lines that do not exist.

Detected by joining the list to the order lines (`profile.json →
corrections_summary`, `corrections_exact_duplicate_rows`,
`promo_window_discounted_share_by_channel`). In FS2603A, 85 % of web lines are
discounted and 0 % of app lines; every other promotion's channels are within
2 points of each other.

If uncaught: FS2603A's revenue is overstated by the missing discount, giving a
lift of +2,920 % instead of +2,741 % and 0.90 M GHS too much retail revenue in
the window. Total net revenue moves from 12,430.29 M to 12,428.78 M GHS.

Handled: every row gets one outcome in `curated.finance_corrections` (applied
1,852 · duplicate_in_file 2 · no_matching_order_line 5). Corrections are
applied by MERGE (`src/kloudkart/orders.py`), with the exported value kept in
`discount_ghs_exported` and the reason, date and run recorded on the line
(migration M002). The tags `finance-2026-09-18-before/after` allow time
travel. The five orphans are a warning for Finance to follow up, not an error.

### F-04 Re-sent events (rank 8)

`clickstream/ingest_date=2026-02-16/part-00001-resend.parquet` re-sends 528,371
events first delivered for 9–13 February 2026 (almost all 10–12 February).
Every copy is identical (same payload hash); none conflict.

If uncaught: funnel counts for those days are inflated. FS2602B (Groceries,
10 February 10:00–12:00) falls inside them and would show 4,857 extra purchase
events (`impact.json → events.promos_with_resent_purchase_events`), so its
views and conversion would be wrong. Order revenue is unaffected, so no lift
moves.

Handled: de-duplicated on `event_id`, keeping the first arrival
(`events.drop_duplicates`); `copies_received` records the count. Copies that
differ would stop the run (`raise_error`, test
`test_conflicting_copies_stop_the_job`). The 528,371 copies left out are kept in
`curated.quarantine` with reason `duplicate_event_copy` and the file of the copy
that was kept; only the one resend file is read again to find them. Reconciled:
107,933,783 raw = 107,405,412 curated + 528,371 copies (all 528,371 in the
quarantine).

### F-05 Customer id format (rank 9)

Order exports from 2025-08-02 write `customer_id` as text, `C` + seven digits
(`C0100001`), where earlier exports wrote the number (`100001`).

If uncaught: the same customer becomes two. The reseller's platform orders
would no longer group with its old ones (changing its median and its share),
and a mixed-type column breaks or silently stringifies the analyst's
concatenation.

Handled: a contract per export system; `^C(\d{7})$` → bigint, anything else
quarantined (`bad_customer_id`). Test
`test_platform_customer_ids_become_numbers_and_bad_ones_are_quarantined`.

### F-02 Price units and the anonymous marker (rank 10)

New-platform events carry `price_pesewas` (integer) instead of `price_ghs`
(float), and mark anonymous shoppers `customer_id = 0` instead of NULL. 33.8 M
events are anonymous (31 % on both platforms).

If uncaught: event prices are 100× too high from July 2025, and "customer 0"
becomes by far the largest customer. Promotion revenue is unaffected, since it
comes from orders, which are always in cedis.

Handled: `price_ghs` = pesewas / 100 as decimal, and 0 → NULL. The gate check
`event_price_within_list_price_band` shows 99.95 % of priced events at 50–100 %
of list price.

### F-07 Late arrivals (rank 11)

Platform events arrive up to 7 days after they happen (62.9 M on the day, 7.9 M
a day late, 135 a week late). 501,137 events sit in a later month's folder than
the month they happened in, 167,141 of them legacy events filed under the next
month.

If uncaught: no effect on a full rebuild. A one-month reprocess that read only
its own month's folders would lose the end of the month.

Handled: a month reads its own folders plus 10 days after month end
(`ARRIVAL_LATENESS_DAYS` in `src/kloudkart/config.py`). The gate check
`arrival_lateness_within_window` stops a run if anything arrives later than
that.

### F-13 Dark days (rank 12)

2025-07-12 and 2025-07-13, between the two platforms: no orders, and 395 stray
events from sessions that crossed midnight.

If uncaught: as baseline days they would pull a promotion's baseline down and
its lift up. No promotion's baseline uses them now; the rule matters for any
future comparison.

Handled: excluded from baselines (`config.DARK_DAYS`). The completeness check
accepts them and warns on any other day without events.

### F-15 Micro-batch files (rank 13, speed only)

12.56 M platform events arrive in 8,847 files of 33.2 KB median, beside 386
daily and monthly files. Reading them costs file opens, not bytes.
`events.file_attributes` broadcasts each file's lineage once instead of parsing
the path per row, and the curated events table holds 31 files of ~57 MB (see
[runtime_report.md](runtime_report.md)).

---

## Row reconciliation

Every raw row is accounted for on every run (`audit.reconciliation`, also shown
by `python kk.py status --reconciliation`). The run fails if `unexplained` is
not 0, or if the duplicate copies removed differ from the duplicate copies kept
in the quarantine. Before anything is written, the row counts in the Parquet
footers are checked against the rows Spark read, in total per source.

Nothing is thrown away. A raw row is either in a curated table or in
`curated.quarantine` with its reason: rejected by a rule, or a duplicate copy
that was removed (`duplicate_event_copy`, `superseded_by_later_export`).

| Source | Raw rows (footers) | Curated | Duplicates removed (kept in quarantine) | Quarantined by a rule | Unexplained |
|---|---:|---:|---:|---:|---:|
| clickstream | 107,933,783 | 107,405,412 | 528,371 (F-04) | 0 | 0 |
| order exports | 5,302,360 | 5,081,952 | 220,408 (F-08) | 0 | 0 |
| products | 1,200 | 1,200 | | | |
| promotions | 74 | 74 | | | |
| Finance corrections | 1,859 | 1,852 applied | 2 duplicate rows | 5 no matching line | 0 |

Cross-checks: 5,081,952 purchase events = 5,081,952 order lines; every order
has purchase events (`orders_have_purchase_events`); and no order line's price
differs from the catalogue except FREEGIFT lines
(`order_unit_price_matches_catalogue`).

No row failed a rule in this history. The rules (missing or unknown product,
unknown event type, event dated after its file arrived, before the history
began, purchase without an order id, negative price, malformed customer id)
exist for the exports still to come. The ones most likely to fire are pinned by
tests in `tests/`.

## What looked wrong but isn't

| | Looks like | Is | Evidence |
|---|---|---|---|
| D-1 | 10,661 order lines priced 0 with promo code `FREEGIFT` | gifts: the only lines whose price differs from the catalogue | `profile.json → free_gift_lines`, `unit_price_matches_catalogue` |
| D-2 | Lagos, Nigeria among Ghanaian cities (255,916 lines, 7th largest) | real cross-border customers: same mean line value (1,602 vs 1,581–1,599 GHS), quantity (1.39), cancellation (5.5 % vs 5.3–5.5 %) and app share (43 %) as every Ghanaian city | `profile.json → cities`; curated order lines |
| D-3 | 6.75 M search events with no product and no price | a search has no product | `searches_without_product` |
| D-4 | 30 products sold up to 573 days before their catalogue launch date (2,222 events, 487 order lines) | every one of the 487 lines is a zero-price `FREEGIFT`: products are seeded as gifts before launch. No revenue, and prices otherwise match | curated events and order lines joined to `launched_on` |
| D-5 | Old-storefront timestamps carry no time zone | Accra is UTC+0 all year, so naive local = UTC | F-06 in `events.read_events` |
| D-6 | 122 events dated 2024-09-30, before the history | sessions that started that evening and ran past midnight | F-12; `before_history` keeps them |
| D-7 | 453 events dated 2026-10-01, after the history | the same at the other end | kept in curated.events (reconciliation month 2026-10); outside the hourly mart's hours, and counted as such by `marts_reconcile_with_curated` (no order falls on that day) |
| D-8 | One product (10121) = 17.2 % of all events | a genuinely popular product (it skews tasks, not numbers) | `top_products_share_of_events` |
| D-9 | Overlapping promotions | none overlap | `overlapping_promotions` = [] |
| D-10 | Promotion times "local" | Accra local = UTC | promotions.csv |
| D-11 | ~70 % pending at month end | export timing (F-10), not bad data | `pending_share_by_day_of_month` |
| D-12 | The re-export changes 31,199 statuses | the order lifecycle moving on; the latest is right | F-08 |
| D-13 | Orders per day up 73 % but ordinary-day revenue flat | a real pattern of this history, not an error: the baseline follows it because it only compares nearby weeks | F-14 |

## What could not be verified

One promotion has no comparable ordinary day: FS2601A. It is an early-January
sale, and every same-weekday day within five weeks in the January lull is
itself a promotion day or outside the season. Its window revenue is reported;
its lift is left empty rather than guessed.

Five more have only 2–3 comparable days (FS2412A, FS2412B, FS2512A, FS2512B,
FS2512C: December peaks), so their lifts carry more uncertainty
(`baseline_days`, `retail_net_z`).

Pending revenue (F-10): seven promotions' figures rest mostly on statuses that
may still change.

The five orphan corrections (947 GHS) refer to order lines that are not in any
export. Either Finance mistyped them or the exports miss orders, and nothing in
the data can tell which.
