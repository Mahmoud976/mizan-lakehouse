# Mizan

**A medallion lakehouse that runs on one laptop.** Three incremental sources, one SQL contract that runs on DuckDB and Spark, a data-quality gate that can fail the run, lineage you can inspect, and a dashboard generated from the marts it just built.

[![CI](https://github.com/Mahmoud976/mizan-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Mahmoud976/mizan-lakehouse/actions/workflows/ci.yml)
[![Live demo](https://img.shields.io/badge/live%20demo-open-4f46e5)](https://raw.githack.com/Mahmoud976/mizan-lakehouse/main/docs/demo/index.html)
![Python](https://img.shields.io/badge/python-3.10%2B-3776ab)
![Spark](https://img.shields.io/badge/spark-3.5-e25a1c)
![Airflow](https://img.shields.io/badge/airflow-2.9-017cee)
![DuckDB](https://img.shields.io/badge/duckdb-laptop%20engine-fff000)
![License](https://img.shields.io/badge/license-MIT-16a34a)

**If you have two minutes:** open the [live dashboard](https://raw.githack.com/Mahmoud976/mizan-lakehouse/main/docs/demo/index.html) and read the quality scorecard at the bottom of the page.
**If you are reading the code:** start at `src/mizan/orchestration/graph.py` (the nine tasks and what depends on what), then `src/mizan/engine.py` (the two engines), then `sql/gold/` (the model).

> [!IMPORTANT]
> The data is synthetic. A seeded generator produces 24 months of commerce history in three shapes; the pipeline, the model and the gates are the subject of this repository. Every figure on the dashboard is this pipeline's real output, not a real company's.

## At a glance

| | |
|---|---|
| **Layers** | `bronze → silver → gold`, rebuilt from the source on every run |
| **Sources** | Postgres (watermark + tombstones) · REST API (cursor pagination) · scheduled files (SHA-256 manifest) |
| **Model** | 6 dimensions, 3 facts, 11 marts; the product dimension is versioned, so facts price as of the order date |
| **Quality** | 40 declarative checks in one YAML contract; a critical failure exits non-zero and the publish never runs |
| **Engines** | DuckDB on a laptop, Spark on a cluster, the same SQL on both |
| **Orchestration** | one 9-task graph; 4 Airflow DAGs built from it |
| **Tests** | pytest across connectors, layers, quality, the task graph, the demo and engine parity |
| **Licence** | MIT |

**Contents:** [Pipeline](#the-pipeline) · [Recorded run](#recorded-run) · [Decisions](#decisions) · [Problems and fixes](#problems-hit-and-how-they-were-fixed) · [Run it](#run-it) · [The dashboard](#the-dashboard) · [Data quality](#data-quality) · [Out of scope](#deliberately-out-of-scope) · [Layout](#layout) · [Local vs cloud](#what-runs-locally-and-what-would-need-a-cloud) · [Docs](#documentation)

## The pipeline

```mermaid
flowchart LR
  subgraph SRC["sources"]
    direction TB
    PG[("Postgres<br/>watermark + tombstones")]
    API["REST API<br/>cursor pagination"]
    FILES[/"scheduled files<br/>SHA-256 manifest"/]
  end
  B["bronze<br/>raw, append-only<br/>one partition per batch"]
  SI["silver<br/>typed, deduped<br/>newest wins"]
  G["gold<br/>6 dims, 3 facts<br/>11 marts"]
  Q{{"quality gate<br/>40 checks"}}
  P["publish<br/>dashboard + lineage"]
  PG --> B
  API --> B
  FILES --> B
  B --> SI --> G --> Q --> P
```

| Stage | What happens | Where |
|---|---|---|
| **ingest** | Three connectors, three shapes of incremental read. Each one records its watermark only after the write lands. | `src/mizan/connectors/` |
| **bronze** | Append-only, one partition per batch, every row tagged `_source`, `_batch`, `_ingest_ts`. This is the system of record. | `src/mizan/layers/bronze.py` |
| **silver** | Typed, deduplicated, conformed. Ten tables, one SQL file each. Deduplication is `ROW_NUMBER() … ORDER BY updated_at DESC`, which is also how updates and deletes from the OLTP source are absorbed. | `sql/silver/` (10 files) |
| **gold** | Dimensions, then facts, then marts, in dependency order. Surrogate keys, a generated date dimension, an FX dimension for USD reporting, and a product dimension that carries versions. | `sql/gold/` (6 dims, 3 facts, 11 marts) |
| **quality** | 40 checks: 2 on the scheduled drops as they land in bronze, 38 over silver and gold. Critical failures stop the run before anything publishes. | `src/mizan/quality/` |
| **publish** | `mizan demo` reads the gold marts, the quality report and the lineage log and renders one self-contained HTML page. | `src/mizan/marts/` |

The task graph is the single definition of the pipeline: the local runner executes it, and the Airflow DAGs in `dags/` are built from the same graph, so `make run` and the Compose stack do identical work.

```
ingest.oltp ─┐
ingest.files ─┼─→ silver.build ─→ gold.dimensions ─→ gold.facts ─→ gold.marts ─→ quality.gate ─→ publish.demo
ingest.api  ─┘
```

## Recorded run

The numbers below come from the run that produced the committed dashboard, `docs/demo`. Nothing here is estimated.

| | |
|---|---|
| **Run** | `run-20261229T151617Z-all` |
| **Engine** | DuckDB |
| **Started / wall time** | 2026-12-29 15:16:19 UTC · **43.6 s** |
| **Rows ingested (bronze)** | **1,195,720** |
| **Rows written across all tasks** | 3,078,714 |
| **Task events emitted** | 208 (every task emits one lineage event per output it writes) |
| **Quality gate** | **40 / 40 passed**, 0 critical failures, 100% |
| **Period covered** | 2024-12-01 → 2026-11-30 (24 months) |
| **Gold rows** | 46,000 customers · 732 product versions · 471,478 sales · 186,415 shipments · 11,454 returns · 730 dates |
| **Reconciliation** | 188,222 orders · $13.61M revenue · 38.25% margin · 87.05% on time · 2.53% returns |

The same pipeline on Spark is `make spark`; the parity test asserts both engines return the same result, so the numbers do not depend on which one ran.

## Decisions

The four choices that shaped the repository. Two of them have a written record in [`docs/adr/`](docs/adr).

### 1. The quality gate is a contract, not code

`src/mizan/quality/expectations.yml` holds 40 checks. Two of them are `arrival` checks on the scheduled file drops, and they run in the ingest step rather than at the gate: a missing, empty, truncated or short drop fails the run before the batch is written, so silver is never rebuilt from a partial file. The other 38 run over silver and gold: uniqueness, referential integrity, accepted values, row counts, expressions, freshness and distribution drift. Each one compiles to a single SQL statement, so it runs unchanged on both engines and a failure names the table, the column and the observed value. A `critical` failure exits non-zero and the publish step never runs; a `warning` is recorded and shown on the scorecard.

The checks that matter are the ones that prove the gate can say no: `tests/test_quality.py::test_gate_catches_a_broken_reference` deletes customers that still have orders and asserts the run fails; `test_gate_catches_prices_joined_to_the_current_product_version` and `test_gate_catches_prices_joined_to_the_oldest_product_version` pin every line to one version of its product, in both directions, and assert the run fails while revenue still sums to the same total; and `test_as_of_check_pins_the_version_boundary` pins the interval itself, inclusive at `valid_from` and exclusive at `valid_to`. A gate you have never seen reject anything is a log line.

### 2. Prices are as of the order date, not today's

`dim_product` is a type-2 dimension: every product carries `version_no`, `valid_from` and `valid_to`. `fact_sales` joins to the version that was in force on the order date:

```sql
LEFT JOIN dim_product dp
  ON dp.product_id = l.product_id
 AND l.order_date >= dp.valid_from_date
 AND l.order_date <  dp.valid_to_date
```

Joining to the *current* product row is the classic silent error in a warehouse: the day someone reprices a product, last year's revenue and margin restate themselves and nobody can explain why the numbers moved. The cost is a range join instead of an equality join, and a dimension that has to be closed correctly. Both are cheaper than a finance team that does not trust the marts.

`fact_sales_prices_as_of_order_date` is the check that holds that join in place. It resolves the version that was in force from the line's own product and compares it with the key on the row, so a join that takes the newest version, the oldest one, or another product's version fails the run even though total revenue still reconciles and every other gold check stays green.

### 3. One SQL contract, two engines

Every transform is a `.sql` file under `sql/silver/` and `sql/gold/`. `DuckDBEngine` and `SparkEngine` differ only in how they register Parquet tables and write results. The one real dialect difference, subtracting two dates (an integer in DuckDB, an interval in Spark), is isolated behind a `days_between(a, b)` token that each engine renders.

Why both: Spark is what data engineering job descriptions ask for, and DuckDB is what actually runs on a laptop and in CI in seconds. Two separate implementations would drift apart inside a week, so CI runs the pipeline on both and `tests/test_engine_parity.py` asserts they agree on the same frame. The consequence is deliberate: anything Spark-specific (Delta Lake, Structured Streaming, UDFs) needs a new adapter, not a second code path.

### 4. Commit the watermark after the write

Every connector records its progress only once the data is written. A crash between the write and the state file replays a batch rather than losing it, and because silver is rebuilt from bronze on every run, a replay cannot double-count. That is at-least-once delivery, chosen over exactly-once because it fails safe.

Two smaller decisions are recorded in full in the ADRs: [bronze append-only, silver rebuilt](docs/adr/0001-medallion-layers.md) and [SQL first, two engines, one test](docs/adr/0002-sql-first-two-engines.md).

## Problems hit and how they were fixed

The failures that shaped the repository. All of them are visible in the commit history or the code.

| Problem | Cause | Fix |
|---|---|---|
| The same SQL passed on DuckDB and failed on Spark | Subtracting two dates returns an integer in DuckDB and an interval in Spark | Isolated it behind a `days_between(a, b)` token each engine renders; CI runs both and a parity test asserts they agree |
| CI could not install PyYAML | 5.4.1 had no wheel and its source build failed; 6.0.2 had no wheel path here either and its sdist failed on the new setuptools | Pinned 6.0.5 and required its wheel; PySpark's sdist is built outside pip's isolated build environment |
| The Spark leg failed with no JVM, and pytest errors were swallowed | The runner had no Java, and one long install step hid which part broke | Java installed on both legs, install split into granular steps, pytest failures surfaced instead of absorbed |
| The live demo link returned 404 | GitHub Pages was never enabled, so the Pages workflow had nothing to publish to | Workflow kept dormant; the committed build in `docs/demo` is served through raw.githack, and the same file publishes to Pages when it is switched on |
| A crash mid-batch could lose or double-count data | If the watermark moved before the write landed, data was skipped; if it never moved, the batch replayed forever | Connectors commit the watermark after the write, and silver is rebuilt from bronze so a replay cannot double-count |
| A scheduled drop could reach silver before anyone noticed it was short | Nothing validated the file at the moment it landed; the gate only saw what silver and gold had already absorbed, so a partial load surfaced as cleanup rather than an alert | An `arrival` contract checked in the ingest step: a missing, empty, truncated or short drop exits non-zero before the batch is written, and the file stays out of the manifest until it is complete |
| Generated `egg-info` metadata landed in the repository | An editable install wrote build metadata into the tree | Removed from the repository and kept out of it |

## Run it

Three commands, no Docker and no cloud account:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt && pip install -e .

make seed     # 24 months of synthetic sources (deterministic, seed 42)
make run      # ingest → silver → gold → quality gate → docs/demo/index.html
make test     # the pytest suite, including the gate catching a broken foreign key
```

`make run` takes about half a minute on a laptop with DuckDB; the recorded run above took 43.6 s. The same pipeline on Spark (needs Java 11+):

```bash
make spark    # Spark runs in local[*]
```

The full stack, if you want Airflow and Postgres rather than the local runner:

```bash
make up       # Airflow, Postgres, MinIO, Spark master and worker, mock vendor API
# Airflow   http://localhost:8080  (admin / admin)
# MinIO     http://localhost:9001
# Mock API  http://localhost:8000/v1/fx?limit=5
make down
```

| Command | What it does |
|---|---|
| `make install` | Python dependencies |
| `make seed` | Regenerate the synthetic sources |
| `make run` | Full pipeline on DuckDB, then the demo |
| `make spark` | Same pipeline on Spark |
| `make demo` | Rebuild the dashboard from the existing marts |
| `make test` | pytest |
| `make up` / `make down` | The Docker Compose stack |
| `make psql` | A psql shell on the source database |

Cost on a normal laptop: idle ≈ 2.5–3 GB of RAM (Airflow's scheduler and webserver dominate), peak ≈ 4 GB during a full run, ~7 GB of disk after the first run. `make run` without Docker needs about 1 GB.

## The dashboard

[**Open it**](https://raw.githack.com/Mahmoud976/mizan-lakehouse/main/docs/demo/index.html) — it shows a notice page first, one click opens the dashboard.

[![Mizan dashboard](docs/demo/screenshot-desktop.png)](https://raw.githack.com/Mahmoud976/mizan-lakehouse/main/docs/demo/index.html)

The page is generated, not written by hand. `mizan demo` reads the gold marts of the last run, the quality report and the lineage log, and renders one self-contained HTML file with no CDN, no BI licence and no manual step. It carries revenue by month, channel mix, category performance, top markets, cohort retention, RFM segments, delivery SLA, product performance, the lineage graph with the row count each task wrote, and the quality scorecard.

Because it is generated from the run, it cannot drift from the data: if the run fails the gate, the page is not rebuilt.

## Data quality

The gate is a file, not a convention. The scheduled drops are checked before they are loaded, and the modelled tables are checked after they are built:

```yaml
arrival:
  - name: returns_drop_complete
    source: files
    kind: returns
    pattern: "returns_{period}.csv"
    columns: [return_id, order_id, order_item_id, returned_ts, quantity, reason, refund_amount]
    min_rows: 100
    severity: critical
checks:
  - {name: orders_customer_fk, type: referential_integrity, table: silver_orders,
     column: customer_id, ref_table: silver_customers, ref_column: customer_id, severity: critical}
  - {name: fact_sales_row_parity, type: row_count_equals, table: fact_sales, ref_table: silver_order_items, severity: critical}
  - {name: revenue_no_drift, type: distribution_drift, table: fact_sales, column: revenue_usd, z_threshold: 4, severity: warning}
```

An arrival check reads the drop itself, before any of it is loaded: a file has to exist for every scheduled period, its header has to be the contracted one, every line has to carry the same number of fields, and the row count has to clear `min_rows` and match `<drop>.control.json` when the source ships one. It runs inside `ingest.files`, so a failure exits non-zero before the batch is written to bronze, silver is never rebuilt from a partial drop, and the file stays out of the manifest until it is complete. `tests/test_arrival.py` truncates a drop, deletes one from the middle of the series and shortens one against its control total, and asserts each one fails the run.

| Check type | Count | Catches |
|---|--:|---|
| `arrival` | 2 | A scheduled drop that is missing, empty, truncated or short of its expected rows |
| `unique` | 11 | Duplicate keys after a merge |
| `expression` | 9 | Business rules that must return zero rows |
| `referential_integrity` | 7 | Orphaned facts and broken dimension references |
| `accepted_values` | 3 | A new channel, status or segment nobody modelled |
| `row_count_min` | 3 | A source that quietly stopped delivering |
| `row_count_equals` | 2 | A fact that no longer reconciles to its source |
| `not_null` | 1 | A key that can be null |
| `freshness` | 1 | A batch that arrived late |
| `distribution_drift` | 1 | Revenue that moved more than 4σ |
| **Total** | **40** | |

## Deliberately out of scope

| Not built | Why, and what it would take |
|---|---|
| **Streaming** | The pipeline is batch with incremental extraction. Kafka and Structured Streaming would be the next layer, not a patch to this one. |
| **Log-based CDC** | The Postgres source moves on `updated_at` watermarks with `is_deleted` tombstones. Debezium or WAL capture is the documented next step, not a claim. |
| **A managed cluster** | Spark runs as `local[*]` in CI and as a Compose profile locally. A real cluster (EMR, Dataproc, Databricks) would change the engine adapter, not the SQL. |
| **Airflow in CI** | The DAGs import the same graph the tested runner executes, and the Compose stack runs Airflow for real, but a CI job that boots Airflow is not there yet. |
| **Real data** | The generator is seeded and deterministic. Swapping in real sources means writing connectors, not changing the contract. |
| **100× the volume** | Silver is rebuilt in full on every run, which costs seconds at this size. At 100× it would become incremental with a merge key, and bronze would move to a table format with snapshots. |

## Layout

```
src/mizan/
  connectors/    oltp.py (watermark + tombstones) · files.py (manifest) · api.py (cursor)
  layers/        bronze.py · silver.py · gold.py
  quality/       checks.py + arrival.py + expectations.yml (the contract)
  orchestration/ graph.py (one task graph) · runner.py (local execution)
  marts/         demo.py + template.html (the published page)
  engine.py      DuckDBEngine and SparkEngine
  lineage.py     one event per output, feeds the dashboard
  generator.py   deterministic synthetic sources
sql/silver/      10 SQL files, one per conformed table
sql/gold/        6 dimensions, 3 facts, 11 marts
dags/            4 Airflow DAGs built on the same graph
infra/           docker-compose.yml, Airflow image, mock API
docs/            adr/, data-dictionary.md, the generated demo
landing/         scheduled files for the file connector
tests/           connectors, layers, quality, graph and demo, engine parity, generator
```

## What runs locally and what would need a cloud

| Local (this repo) | Cloud equivalent | Exercised in CI |
|---|---|---|
| MinIO | S3 / GCS / ADLS | local-disk path only; the S3 backend is implemented but not in CI |
| Postgres in Compose | RDS / Cloud SQL | the snapshot backend runs in CI; the Postgres backend runs in Compose |
| Spark master + worker | EMR / Dataproc / Databricks | `local[*]` only |
| Airflow in Compose | MWAA / Cloud Composer | the DAGs run on the same graph in CI; Airflow itself is not started in CI |
| Static dashboard (raw.githack, Pages-ready) | QuickSight / Looker Studio | yes, the page is rebuilt on every run |
| DuckDB engine | Athena / BigQuery for laptop-scale SQL | yes |

## Documentation

| Document | What is in it |
|---|---|
| [`docs/adr/0001-medallion-layers.md`](docs/adr/0001-medallion-layers.md) | Why bronze is append-only and silver is rebuilt, and what changes at 100× volume |
| [`docs/adr/0002-sql-first-two-engines.md`](docs/adr/0002-sql-first-two-engines.md) | Why every transform is SQL and how the two engines are kept honest |
| [`docs/data-dictionary.md`](docs/data-dictionary.md) | Columns, types and meanings for the silver and gold tables |
| [`docs/demo/index.html`](docs/demo/index.html) | The generated dashboard for the recorded run |

## Licence

MIT — see [LICENSE](LICENSE).
