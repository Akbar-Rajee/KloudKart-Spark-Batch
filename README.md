# Kloud Kart: two years of history, curated

A batch pipeline that turns two years of raw storefront and order exports into
a clean history that can be corrected and queried: Apache Iceberg tables in
the catalog `lake`. It answers Nana's question: what did the promotions
actually do?

Everything runs on one ordinary machine inside Docker: Spark 4.1 in local mode
with 4 CPUs and 6 GB, and a "laptop" container with 2 CPUs and 2 GB.

## Results

| Question | Answer | Where |
|---|---|---|
| What did the promotions do? | All 73 comparable promotions sold more than ordinary days; a typical flash sale took about 13 times an ordinary day's revenue for those hours (range 2.4 to 96). Deeper discounts did not buy bigger jumps | [memo](docs/client_memo.md) |
| Can the data be trusted? | Every raw row is accounted for: curated, or quarantined with a reason. Unexplained rows: 0 | [data findings](docs/data_findings.md) |
| Does a single machine do? | Pandas on the 2 GB laptop fails at 3 % of the history. DuckDB fails on the raw files; on merged files it builds the core tables in ~13 min on the 6 GB box but runs out of memory at 3x | [runtime report](docs/runtime_report.md) §1, §6 |
| Does Spark meet the targets? | One month: met for an ordinary month (2025-11: 140.4–158.5 s over three quiet runs of the final code on 19 Dec; earlier a median of 164 s over 13 runs, 4 of them over 180 s on a hot host; against 180 s); the month holding Finance's corrections (2026-03): 146.2–150.4 s over three runs on 19 Dec (job times, without Spark start-up; 162.8–170.1 s on 17 Dec). Full rebuild: met, median 1,118.1 s (18 min 38 s) over three quiet runs of the final code, 1,112.3-1,122.6 s, against 20 min (19 Dec; 1,138.6 s on 17 Dec); over 20 min when other work shares the laptop | runtime report §5 |
| Is a cluster needed? | Not today; one larger machine first. Measured at 3 times today's volume on this box: a month takes 310-433 s and the full rebuild runs out of memory, so that machine needs more memory as well as cores. The answer changes beyond about 4 times today's volume | [ADR-001](decisions/ADR-001-distributed-processing.md) |

## Documents

All write-ups are in [docs/](docs/).

| Read this | For |
|---|---|
| [client_memo.md](docs/client_memo.md) | The answer for Nana, in business language |
| [data_findings.md](docs/data_findings.md) | Every data problem, how it was found, what it does to the numbers, row reconciliation |
| [runtime_report.md](docs/runtime_report.md) | Measurements: the Pandas failure, Spark runs, tuning, file layout, targets |
| [decisions/](decisions/) | Decision records: [001 distributed processing](decisions/ADR-001-distributed-processing.md), [002 table layout](decisions/ADR-002-table-layout.md), [003 duplicates and corrections](decisions/ADR-003-duplicates-and-corrections.md), [004 uneven work](decisions/ADR-004-uneven-work.md), [005 contracts and write-audit-publish](decisions/ADR-005-contracts-and-write-audit-publish.md); how lift is measured is in [data findings](docs/data_findings.md) |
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
  MAIN --> LIVE["the live pipeline<br/>(next phase)"]
```

Every write goes to each table's `staging` branch. Readers only see `main`,
which moves forward in one step after the row reconciliation, the quality
gate and the mart reconciliation pass. A job killed half way leaves `main` as
it was, and running the same command again recovers.

### Tables

| Table | One row per | Partitioning | Notes |
|---|---|---|---|
| `curated.events` | storefront event | months(event_ts) | both platforms, one set of event names, duplicates removed |
| `curated.order_lines` | (order_id, line_no) | months(order_ts) | latest export wins, clock fix, Finance corrections with their reason (added by migration M002) |
| `curated.products`, `curated.promotions` | reference row | none | |
| `curated.finance_corrections` | row of Finance's list | none | what happened to every row (applied, duplicate, no matching line...) |
| `curated.quarantine` | raw row not in the curated tables | (source, period_month) | the raw row as JSON, with the reason: rejected by a rule, or a removed duplicate copy (`duplicate_event_copy`, `superseded_by_later_export`) with the file of the copy that was kept. Nothing is thrown away |
| `marts.hourly_activity` | hour and category | months (years before migration M006) | base for promotion windows and baselines |
| `marts.daily_category_activity` | day and category | years | Adwoa's "last 90 days by day and category" (migration M001) |
| `marts.promo_performance` | promotion | none | in-window against comparable ordinary days; lift range and trust grade with reasons (migration M005) |
| `marts.promo_baseline_days` | promotion and baseline day | none | which days each promotion was compared with |
| `audit.*` | runs, reconciliation, dq_results, source_files, schema_migrations | | the paper trail |

## Running it

Prerequisites: Docker with Compose v2 on a host with cgroup v2 (Docker Desktop
and current Linux distributions; the memory sampler `src/bench/mem_sampler.sh`
reads it and stops with a message without it), and Python 3.10 or newer on the
host (standard library only). Everything else is pinned: the image by tag and
digest in `compose.yml` (Spark 4.1.2, Java 21, Python 3.13), the Iceberg
runtime 1.11.0 in `spark-defaults.conf`, and the two extra packages in
`requirements.txt`. `kk.py` is the only command file and works the same on
Windows, macOS and Linux. Run every command from the repository root;
`python kk.py help` gives the full list.

```text
copy .env.example to .env and set COHORT and JUPYTER_TOKEN

python kk.py up                       start the containers
python kk.py generate                 full history (generate dev: 2 % copy)
python kk.py migrate                  apply table migrations (safe to repeat)
python kk.py rebuild                  full rebuild of curated tables and marts, published in one step
python kk.py month 2026-03            reprocess one month only
python kk.py verify-month 2026-03     month reprocess, published only if it equals what is published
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
python kk.py replicate 3 history      stored 3x copy (6.1 GB), with manifest and checksums,
                                      for: python kk.py --data history_x3 --env bench rebuild
python kk.py baseline                 the analyst's Pandas script on the 2 GB laptop
python kk.py duckdb spark 1           DuckDB single-machine alternative
python kk.py compare-promo CSV        DuckDB's promotion table vs Spark's, promotion by promotion
python kk.py compact history          merge the raw files per arrival folder (for: duckdb ... compacted)
python kk.py partition-evolution      M006 replayed on a copy: yearly and monthly files side by side
python kk.py tuning DATASET [write]   tuning before/after ladder -> evidence/tuning
python kk.py deps                     once, before test or duckdb (installs requirements.txt)
python kk.py test                     unit tests
```

Development copy: `python kk.py --data dev --env dev rebuild` writes to the
`dev_*` namespaces and can never touch what Adwoa queries.

Paths: every folder the jobs use derives from one root, `KK_ROOT` (default
`/home/jovyan`, the container's home, where `compose.yml` mounts `work/`,
`data/` and `lake/`). `KK_DATA_ROOT`, `KK_LAKE_DIR` and `KK_EVIDENCE_DIR`
override single folders (`src/kloudkart/config.py`); the warehouse path in
`spark-defaults.conf` must match `KK_LAKE_DIR`.

What a run leaves behind: the curated tables and marts in the `lake` catalog
(published only if every check passed), one record per run in `audit.runs`
and `evidence/runs/<env>/` (with the commit of the code that ran), and the row
reconciliation and quality results in `audit.reconciliation` and
`audit.dq_results`. `python kk.py status` reads them back. Every report file
is written whole or not at all (to a temporary file, then renamed), so a
failed job never leaves half a report.

## Layout

```text
README.md              this file
kk.py                  command runner (host side, wraps docker compose)
compose.yml            containers, pinned image and fixed limits (adapted from the starter bundle)
spark-defaults.conf    Iceberg catalog and Spark defaults (adapted from the starter bundle)
ruff.toml              lint settings (`uvx ruff check src tests kk.py`)
requirements.txt       the two packages the image lacks, pinned
.python-version        the pipeline's Python version (the image's)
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
    quality.py         row reconciliation, quarantine, quality gate thresholds
    marts.py           hourly and daily activity, promotion performance
    pipeline.py        one code path for the full rebuild and one month
    runs.py            run id, lock, disk guard, run record, staging and publish
    memory_guards.py   refuses to start unless Java's memory bounds are live
    files.py           report files written atomically
    tables.py          Iceberg table definitions
    migrations.py      requirement changes applied to existing tables (M001-M006)
    jobs/              build, maintenance, rollback, status, profile, impact,
                       iceberg_evidence
  bench/               layout, skew and scale tests, DuckDB, memory sampler,
                       stage report, events design probe, raw-file compaction,
                       promotion comparison, partition evolution, Spark UI
tests/                 unit tests on hand-made rows
docs/                  memo, data findings, runtime report, improvement, querying
decisions/             decision records ADR-001 to ADR-005 (index in its README)
runbooks/              recovery.md: the on-call runbook
postmortems/           incident write-ups and their template
evidence/              what every run wrote: the numbers in the reports (index in its README)
```

## Rules kept

* Every raw source is read with an explicit schema. File footers are checked
  first. No schema inference, no merging.
* Only built-in Spark functions on events and order lines. No Python or Pandas UDFs.
* Raw exports are never changed. Output goes only to the `lake` catalog and
  to `evidence/`.
* Every measurement was taken inside the containers with their fixed limits.
* The only secret (the Jupyter token) lives in `.env`, which is never shared or committed.

## Assumptions and limitations

* The history is the generated two-year export (October 2024 to September
  2026) for one cohort, `Cohort-1` (written with a hyphen; the Streaming
  lab's feed was generated as `Cohort_1`). Its defects are measured, not assumed, in the data
  findings.
* Promotion lift compares each promotion with ordinary days of the same
  weekday, hours and season. That is an estimate, not a controlled
  experiment: each promotion carries a trust grade, and 13 of the 74 carry
  a caveat (data findings, "How lift is measured").
* The full rebuild meets its 20-minute target on this machine with little to
  spare (median 18 min 38 s over three runs, 77-88 s to spare, 19 Dec), and only on a quiet host: a video call or a
  virus scan on the same laptop pushed it to 22-27 min. Identical runs on this
  host differ by up to 9 %, so a single run is not a verdict.
* DuckDB on merged files was tested on the full history and at 3x
  (runtime report §6), in one configuration at 3x. A month-at-a-time DuckDB
  build was not tried.
* The two incident drills were rehearsed on the dev tables on 15 December
  ([post-mortem](postmortems/2026-12-15-drill-rehearsal.md), written three days
  late) and again on the final code on 19 December, with one post-mortem per
  drill written the same day ([drill 1](postmortems/2026-12-19-drill1-killed-rebuild.md),
  [drill 2](postmortems/2026-12-19-drill2-renamed-column.md)); the live drills
  are run with the instructor.
* Nothing schedules the build or checks on it. A failed or unfinished run is
  found only when someone runs `python kk.py status`. For daily use, a
  scheduler runs the build and alerts on a failed or missing run.
* After a reboot, `python kk.py up` must be run by hand: the containers have no
  restart policy.
* One disk holds everything. The raw exports and the lake are Docker volumes on
  this laptop, with no backup, and `docker compose down -v` deletes both. For
  daily use, the raw exports belong in backed-up storage, since every table can
  be rebuilt from them.
* Spark's event logs (`lake/spark-events`) are never deleted, and they share
  the volume the 12 GB free-space check guards. Delete old ones before they
  stop a run.
* The one-writer lock covers the `kk.py` jobs only. A write to the lake from a
  notebook is not locked out, so do not write from notebooks while a job or
  `maintain` runs.
