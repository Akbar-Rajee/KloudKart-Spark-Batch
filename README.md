# Kloud Kart: two years of history, curated

A batch pipeline that turns two years of raw storefront and order exports into
a clean history that can be corrected and queried: Apache Iceberg tables in
the catalog `lake`. It answers Nana's question: what did the promotions
actually do?

Everything runs on one ordinary machine inside Docker: Spark 4.1 in local mode
with 4 CPUs and 6 GB, and a "laptop" container with 2 CPUs and 2 GB.

## Documents

All write-ups are in [docs/](docs/).

| Read this | For |
|---|---|
| [memo.md](docs/memo.md) | The answer for Nana, in business language |
| [data_findings.md](docs/data_findings.md) | Every data problem, how it was found, what it does to the numbers, row reconciliation |
| [runtime_report.md](docs/runtime_report.md) | Measurements: the Pandas failure, Spark runs, tuning, file layout, targets |
| [decisions/](decisions/) | Decision records: [001 distributed processing](decisions/ADR-001-distributed-processing.md), [002 table layout](decisions/ADR-002-table-layout.md), [003 duplicates and corrections](decisions/ADR-003-duplicates-and-corrections.md), [004 uneven work](decisions/ADR-004-uneven-work.md), [005 measuring lift](decisions/ADR-005-measuring-lift.md), [006 contracts and write-audit-publish](decisions/ADR-006-contracts-and-write-audit-publish.md) |
| [runbooks/recovery.md](runbooks/recovery.md) | On call: did it finish, recover, re-run a month, roll back |
| [postmortems/](postmortems/) | Incident write-ups, and the template for new ones |
| [improvement.md](docs/improvement.md) | The improvement beyond the brief |
| [querying.md](docs/querying.md) | How Adwoa queries the tables (SQL examples, time travel) |
| [evidence/](evidence/README.md) | The proof behind every number, by topic |
| [resources/](resources/README.md) | What the mentor supplied: the lab brief and the starter bundle, as received |

## How it works

```mermaid
flowchart LR
  subgraph raw["Raw exports (read only)"]
    CS["clickstream/<br/>legacy year=/month=<br/>platform ingest_date="]
    OR["orders/<br/>export_date="]
    REF["reference/<br/>products, promotions"]
    FC["corrections/<br/>finance_corrections.csv"]
  end
  subgraph job["Batch job (rebuild or one month)"]
    C1["1 find files, check schema contracts<br/>(stop on any change)"]
    C2["2 one shape, check rows<br/>(quarantine with a reason)"]
    C3["3 remove duplicates<br/>(events: key-only shuffle;<br/>orders: latest export wins)"]
    C4["4 Finance corrections<br/>MERGE, tagged before and after"]
    C5["5 reconcile rows, quality gate"]
    C6["6 marts, then reconcile<br/>marts = curated, exactly"]
  end
  subgraph lake["Iceberg catalog lake"]
    ST[("staging branch<br/>(readers never see it)")]
    MAIN[("main<br/>curated.* / marts.*")]
    AUD[("audit.*<br/>runs, reconciliation,<br/>dq_results, source_files")]
  end
  CS & OR & REF & FC --> C1 --> C2 --> C3 --> ST
  ST --> C4 --> ST
  ST --> C5 --> C6 --> ST
  C5 & C6 -. results .-> AUD
  ST == "7 publish: fast-forward,<br/>only if every check passed" ==> MAIN
  MAIN --> A["Adwoa (SQL)"]
  MAIN --> M5B["Module 5B live pipeline"]
```

Every write goes to each table's `staging` branch. Readers only see `main`,
which moves forward in one step after the row reconciliation, the quality
gate and the mart reconciliation pass. A job killed half way leaves `main` as it was, and running the same
command again recovers.

### Tables

| Table | One row per | Partitioning | Notes |
|---|---|---|---|
| `curated.events` | storefront event | months(event_ts) | both platforms, one set of event names, duplicates removed |
| `curated.order_lines` | (order_id, line_no) | months(order_ts) | latest export wins, clock fix, Finance corrections with their reason (M002) |
| `curated.products`, `curated.promotions` | reference row | none | |
| `curated.finance_corrections` | row of Finance's list | none | what happened to every row (applied, duplicate, no matching line...) |
| `curated.quarantine` | raw row not in the curated tables | (source, period_month) | the raw row as JSON, with the reason: rejected by a rule, or a removed duplicate copy (`duplicate_event_copy`, `superseded_by_later_export`) with the file of the copy that was kept. Nothing is thrown away |
| `marts.hourly_activity` | hour and category | years | base for promotion windows and baselines |
| `marts.daily_category_activity` | day and category | years | Adwoa's "last 90 days by day and category" (M001) |
| `marts.promo_performance` | promotion | none | in-window against comparable ordinary days; lift range and trust grade with reasons (M005) |
| `marts.promo_baseline_days` | promotion and baseline day | none | which days each promotion was compared with |
| `audit.*` | runs, reconciliation, dq_results, source_files, schema_migrations | | the paper trail |

## Running it

You need Docker and Python 3.10 or newer. `kk.py` is the only command file and
works the same on Windows, macOS and Linux. Run `python kk.py help` for the
full list.

```text
copy .env.example to .env and set COHORT and JUPYTER_TOKEN

python kk.py up                       start the containers
python kk.py generate                 full history (generate dev: 2 % copy)
python kk.py migrate                  apply table migrations (safe to repeat)
python kk.py rebuild                  full rebuild of curated tables and marts, published in one step
python kk.py month 2026-03            reprocess one month only
python kk.py verify-month 2026-03     prove the month reprocess equals the full rebuild
python kk.py maintain                 compaction, snapshot expiry, orphan clean-up
python kk.py status                   did the last run finish? what is published?
python kk.py status --reconciliation  plus the row reconciliation per month
python kk.py iceberg-evidence         checked report: history, schema/partition evolution, time travel
python kk.py clean-scratch            remove Spark scratch a killed job left in /tmp
python kk.py rollback --to-run ID     every table back to what that run published
python kk.py profile                  data diagnosis -> evidence/findings
python kk.py impact                   what each data problem does to the lifts
python kk.py layout                   file layout tests -> evidence/layout
python kk.py skew                     hot-product skew tests -> evidence/skew
python kk.py scale --replicas 3 --scope 2025-11   3x volume without storing it
python kk.py baseline                 the analyst's Pandas script on the 2 GB laptop
python kk.py duckdb spark 1           DuckDB single-machine alternative
python kk.py tuning                   tuning before/after ladder -> evidence/tuning
python kk.py deps                     once, before test or duckdb
python kk.py test                     unit tests
```

Development copy: `python kk.py --data dev --env dev rebuild` writes to the
`dev_*` namespaces and can never touch what Adwoa queries.

## Layout

```text
kk.py                  command runner (host side, wraps docker compose)
compose.yml            containers and their fixed limits (adapted from the starter bundle)
spark-defaults.conf    Iceberg catalog and Spark defaults (adapted from the starter bundle)
.env.example           settings template; copy to .env (never commit .env)
resources/             everything the mentor supplied, kept as received
  lab-brief/           the lab requirements register (brief, rubric, checklist)
  starter-bundle/      generate_history.py and analyst_promo_report.py (run from here,
                       unmodified), plus the original README, compose file, Spark
                       config and .env.example for comparison
src/
  main.py              entry point for every Spark job (spark-submit)
  kloudkart/           the pipeline package
    config.py          paths, dates, table names
    session.py         Spark settings and tuning profiles
    sources.py         schema contracts for every raw source, file checks
    scope.py           month and arrival-window helpers
    events.py          clickstream rules, duplicate removal
    orders.py          order rules, latest export wins, Finance corrections
    quality.py         row reconciliation, quarantine, quality checks
    marts.py           hourly and daily activity, promotion performance
    pipeline.py        one code path for the full rebuild and one month
    runs.py            run id, lock, disk guard, run log, staging and publish
    tables.py          Iceberg table definitions (v1)
    migrations.py      requirement changes applied to existing tables
    jobs/              build, maintenance, rollback, status, profile, impact
  bench/               layout, skew and scale tests, DuckDB, memory probe, stage report
tests/                 unit tests on hand-made rows
docs/                  every write-up
evidence/              run logs, stage metrics, profiles: the numbers in the reports
```

## Rules kept

* Every raw source is read with an explicit schema. File footers are checked
  first. No schema inference, no merging.
* Only built-in Spark functions on events and order lines. No Python or Pandas UDFs.
* Raw exports are never changed. Output goes only to the `lake` catalog and
  to `evidence/`.
* Every measurement was taken inside the containers with their fixed limits.
* The only secret (the Jupyter token) lives in `.env`, which is never shared or committed.
