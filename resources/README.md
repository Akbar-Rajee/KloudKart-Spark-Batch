# Resources supplied for Lab 05A

Everything in this folder came from the mentor and is kept as received.
Nothing here is edited; the project's own files are elsewhere.

| Path | What it is | How the project uses it |
|---|---|---|
| `lab-brief/DE05_Lab_Requirements_Register_Updated.md` | The lab requirements: brief, deliverables, rubric, submission checklist | The checklist the work is traced against |
| `starter-bundle/generate_history.py` | Generates the two-year export for a cohort (`--scale` for a small copy) | Run unmodified by `python kk.py generate` |
| `starter-bundle/analyst_promo_report.py` | The analyst's original Pandas script | Run unmodified as the single-machine baseline (`python kk.py baseline`) |
| `starter-bundle/docker-compose.yml` | The supplied containers and limits | Adapted into `../compose.yml` (same limits: Spark 4 CPU / 6 GB, laptop 2 CPU / 2 GB) |
| `starter-bundle/spark-defaults.conf` | The supplied Iceberg catalog `lake` | Adapted into `../spark-defaults.conf` (driver heap 4 GB, with Java's other memory capped in `spark.driver.extraJavaOptions`; see the post-mortem) |
| `starter-bundle/.env.example` | Settings template (empty values) | Adapted into `../.env.example`; your own `.env` is never committed |
| `starter-bundle/README.md` | The supplied start-up instructions | Superseded by `../README.md` |

The brief also names `Resources/templates.md` (ADR, findings, memo and
measurement templates). It was not in the bundle supplied, so the documents
follow the structure the register describes instead.

To see exactly what the project changed in a supplied file:

```bash
git diff --no-index resources/starter-bundle/docker-compose.yml compose.yml
```
