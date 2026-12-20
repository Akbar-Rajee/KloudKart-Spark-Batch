"""What each data problem would do to the promotion numbers if nobody caught it.

    python kk.py impact     reads the published tables, writes evidence

docs/data_findings.md ranks the problems by how much they could mislead the
decision. This job is the evidence for that ranking. It starts from the
published, corrected history and puts back ONE problem at a time, then
recomputes every promotion's headline figure (retail revenue lift against
comparable ordinary days, as the promo_performance mart defines it). The gap
between the variant and the correct figure is what that problem costs, per
promotion.

Variants (each puts back exactly one problem):

    correct          the published definition
    reseller         the bulk buyer's orders left in
    reexport         re-exported order lines counted once per copy
    clock_skew       app orders placed at the time the gateway recorded
    finance          Finance's discount corrections not applied
    returned         returned lines counted as revenue
    analyst          all of the above at once, which is what the analyst's
                     script really measures (and it has no baseline)

Event variants (funnel figures, not revenue):

    views_old_name   views counted under the old event name only ('page_view')
    resent_events    re-sent events counted twice

Read-only and takes no lock. Output: evidence/findings/<env>/impact.json and
impact_by_promo.csv
"""

from __future__ import annotations

import csv
import io
import json

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from kloudkart.files import write_json_atomic, write_text_atomic

from .. import config as C
from ..marts import BULK_MEDIAN_QTY, bulk_buyers
from ..session import build_session

REVENUE_VARIANTS = ["correct", "reseller", "reexport", "clock_skew", "finance", "returned",
                    "analyst"]
EVENT_VARIANTS = ["views", "views_old_name", "purchase_events", "purchase_events_resent"]
MATERIAL_PP = 0.05   # a lift that moves 5 percentage points changes the story


def _with_all(df: DataFrame, keys: list[str], metrics: list[str]) -> DataFrame:
    """Per-category hourly sums plus a whole-site row (category 'ALL')."""
    by_cat = df.groupBy("hour_start", "category", *keys).agg(
        *[F.sum(m).alias(m) for m in metrics])
    site = df.groupBy("hour_start", *keys).agg(*[F.sum(m).alias(m) for m in metrics]) \
             .withColumn("category", F.lit("ALL"))
    return by_cat.unionByName(site)


def hourly_revenue_variants(lines: DataFrame) -> DataFrame:
    """Hourly retail revenue under each variant definition."""
    bulk = bulk_buyers(lines)
    ol = lines.join(F.broadcast(bulk), "customer_id", "left") \
              .withColumn("is_bulk", F.coalesce("is_bulk", F.lit(False)))
    booked = F.col("status").isin("delivered", "pending")
    retail = ~F.col("is_bulk")
    net = F.col("net_ghs").cast("double")
    net_exported = (F.col("gross_ghs") - F.col("discount_ghs_exported")).cast("double")
    zero = F.lit(0.0)

    def when(cond, val):
        return F.when(cond, val).otherwise(zero)

    # Every variant is bucketed by the true order time ...
    at_true = ol.withColumn("hour_start", F.date_trunc("hour", "order_ts")).select(
        "hour_start", "category",
        when(booked & retail, net).alias("correct"),
        when(booked, net).alias("reseller"),
        when(booked & retail, net * F.col("export_copies")).alias("reexport"),
        F.lit(0.0).alias("clock_skew"),
        when(booked & retail, net_exported).alias("finance"),
        when((booked | (F.col("status") == "returned")) & retail, net).alias("returned"),
        F.lit(0.0).alias("analyst"))
    # ... except the ones that use the time the gateway recorded.
    at_recorded = ol.withColumn("hour_start", F.date_trunc("hour", "order_ts_recorded")).select(
        "hour_start", "category",
        *[F.lit(0.0).alias(v) for v in REVENUE_VARIANTS if v not in ("clock_skew", "analyst")],
        when(booked & retail, net).alias("clock_skew"),
        # analyst: not cancelled, every copy, recorded time, exported discount, everyone
        when(F.col("status") != "cancelled", net_exported * F.col("export_copies")).alias("analyst"))
    both = at_true.unionByName(at_recorded)
    return _with_all(both, [], REVENUE_VARIANTS)


def hourly_event_variants(events: DataFrame) -> DataFrame:
    t = F.col("event_type")
    ev = events.withColumn("hour_start", F.date_trunc("hour", "event_ts")).select(
        "hour_start", "category",
        (t == "view").cast("long").alias("views"),
        ((t == "view") & (F.col("source_system") == "legacy")).cast("long").alias("views_old_name"),
        (t == "purchase").cast("long").alias("purchase_events"),
        F.when(t == "purchase", F.col("copies_received")).otherwise(0).cast("long")
         .alias("purchase_events_resent"))
    return _with_all(ev, [], EVENT_VARIANTS)


def window_figures(hourly: DataFrame, metrics: list[str],
                   perf: DataFrame, baseline_days: DataFrame) -> DataFrame:
    """In-window sum and baseline-day mean of each metric, per promotion."""
    p = perf.select("promo_code", F.col("category").alias("scope_category"), "starts_at",
                    "ends_at", F.to_date("starts_at").alias("promo_date"))
    h = hourly.select("hour_start", F.col("category").alias("h_cat"), *metrics)

    def sums(frame, start, end, key):
        j = frame.join(h, (h.h_cat == frame.scope_category)
                       & (h.hour_start >= start) & (h.hour_start < end))
        return j.groupBy(*key).agg(*[F.sum(m).alias(m) for m in metrics])

    inside = sums(p, p.starts_at, p.ends_at, ["promo_code"])
    bd = (p.join(baseline_days, "promo_code")
          .withColumn("off", F.datediff("baseline_date", "promo_date"))
          .withColumn("b_start", F.col("starts_at") + F.make_dt_interval(days=F.col("off")))
          .withColumn("b_end", F.col("ends_at") + F.make_dt_interval(days=F.col("off"))))
    b = sums(bd, bd.b_start, bd.b_end, ["promo_code", "baseline_date"]) \
        .groupBy("promo_code").agg(*[F.avg(m).alias("base_" + m) for m in metrics])
    return p.select("promo_code").join(inside, "promo_code", "left").join(b, "promo_code", "left")


def summarise(rows: list[dict]) -> dict:
    out = {}
    with_base = [r for r in rows if r.get("base_correct")]
    for v in REVENUE_VARIANTS[1:]:
        deltas, flips, material = [], [], []
        for r in with_base:
            lc = r["correct"] / r["base_correct"] - 1
            lv = (r[v] / r["base_" + v] - 1) if r.get("base_" + v) else None
            if lv is None:
                continue
            d = lv - lc
            deltas.append((abs(d), r["promo_code"], round(lc, 4), round(lv, 4)))
            if abs(d) >= MATERIAL_PP:
                material.append(r["promo_code"])
            if (lc > 0) != (lv > 0):
                flips.append(r["promo_code"])
        deltas.sort(reverse=True)
        rev_c = sum(r["correct"] for r in rows)
        rev_v = sum(r[v] for r in rows)
        out[v] = {
            "promos_with_baseline": len(with_base),
            "promos_lift_moves_5pp_or_more": len(material),
            "promos_whose_lift_changes_sign": flips,
            "mean_abs_lift_change_pp": round(100 * sum(d[0] for d in deltas) / len(deltas), 2)
            if deltas else None,
            "largest_changes": [
                {"promo_code": c, "correct_lift": lc, "variant_lift": lv}
                for _, c, lc, lv in deltas[:5]],
            "in_window_revenue_ghs": {"correct": round(rev_c, 2), "variant": round(rev_v, 2),
                                      "change": round(rev_v - rev_c, 2)},
        }
    return out


def impact(args) -> int:
    s = C.load_settings()
    spark = build_session("kk-impact", "tuned")
    lines = spark.table(s.table("order_lines"))
    events = spark.table(s.table("events"))
    perf = spark.table(s.table("promo_performance"))
    bdays = spark.table(s.table("promo_baseline_days")).select("promo_code", "baseline_date")

    rev = hourly_revenue_variants(lines).cache()
    evs = hourly_event_variants(events).cache()
    fr = window_figures(rev, REVENUE_VARIANTS, perf, bdays)
    fe = window_figures(evs, EVENT_VARIANTS, perf, bdays)
    meta = perf.select("promo_code", "promo_name", "category", "kind", "starts_at",
                       "retail_net_lift", "retail_net_z")
    rows = [r.asDict() for r in meta.join(fr, "promo_code").join(fe, "promo_code")
            .orderBy("starts_at").collect()]
    for r in rows:
        for k, v in list(r.items()):
            if hasattr(v, "isoformat"):
                r[k] = v.isoformat()

    # Funnel: platform-era promotions where the old event name sees no views at all.
    no_views = [r["promo_code"] for r in rows if r["views"] and not r["views_old_name"]]
    resent = [{"promo_code": r["promo_code"],
               "extra_purchase_events": r["purchase_events_resent"] - r["purchase_events"]}
              for r in rows if r["purchase_events_resent"] != r["purchase_events"]]

    # The analyst ranks promotions by revenue in the window; we rank by lift.
    by_rev = sorted(rows, key=lambda r: -(r["analyst"] or 0))
    by_lift = sorted([r for r in rows if r["retail_net_lift"] is not None],
                     key=lambda r: -r["retail_net_lift"])
    top_n = 10
    overlap = len({r["promo_code"] for r in by_rev[:top_n]}
                  & {r["promo_code"] for r in by_lift[:top_n]})

    report = {
        "definition": "retail revenue lift = in-window retail net revenue / mean of the "
                      "same clock window on comparable ordinary days - 1 (data findings: How lift is measured)",
        "bulk_median_qty_threshold": BULK_MEDIAN_QTY,
        "revenue_variants": summarise(rows),
        "events": {
            "promos_with_views_but_zero_under_old_event_name": len(no_views),
            "of_promos": len(rows),
            "promos_with_resent_purchase_events": resent,
        },
        "analyst_ranking": {
            "top10_by_window_revenue": [r["promo_code"] for r in by_rev[:top_n]],
            "top10_by_retail_lift": [r["promo_code"] for r in by_lift[:top_n]],
            "overlap": overlap,
        },
    }
    out_dir = s.evidence_dir / "findings" / s.env
    out_dir.mkdir(parents=True, exist_ok=True)
    write_json_atomic(out_dir / "impact.json", report)
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(rows[0].keys()), lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    write_text_atomic(out_dir / "impact_by_promo.csv", buf.getvalue())
    print(json.dumps(report, indent=2, default=str))
    return 0



def register(sub, common, month_arg) -> None:
    sub.add_parser("impact", help="cost of each data problem to the promotion figures") \
       .set_defaults(func=impact)
