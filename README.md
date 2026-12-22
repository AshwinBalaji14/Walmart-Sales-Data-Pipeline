# Walmart Sales Data Pipeline

An end-to-end batch data engineering pipeline: **CDC ingestion → Databricks medallion architecture (bronze / silver / gold)**, transformed with **dbt**, orchestrated by **Airflow**, running in **Docker Compose** — producing a **star schema** with **SCD2 dimension history** and **point-in-time fact joins**.

> Full stage-by-stage walkthrough with plain-English explanations: **[PIPELINE_EXPLAINED.md](./PIPELINE_EXPLAINED.md)**
>
> Complete PDF with all diagrams and interview Q&A: **[`docs/Walmart-Pipeline-Documentation.pdf`](docs/Walmart-Pipeline-Documentation.pdf)**

---

## Tools & Technologies

| Category | Technologies |
|----------|-------------|
| **Orchestration** | `Apache Airflow 3.x` `CeleryExecutor` `Docker Compose` |
| **Transformation** | `dbt` `dbt-databricks` `Jinja SQL` |
| **Warehouse** | `Databricks` `Unity Catalog` `Delta Lake` |
| **Source System** | `PostgreSQL` `psycopg3` |
| **CDC** | `Databricks CDC Job` `databricks-sdk` |
| **Containerization** | `Docker` `Docker Compose` `Redis` `Celery` |
| **Languages** | `Python` `SQL` `Jinja` `Bash` |
| **Patterns** | `Medallion Architecture` `SCD2` `Star Schema` `Incremental Processing` `CDC` |

---

## High-Level Architecture

<p align="center">
  <img src="docs/images/01_high_level_architecture.png" alt="High-Level Architecture" width="100%"/>
</p>

**How it flows:**
1. **Source System** — CSV files loaded into a PostgreSQL `raw` schema (simulating an OLTP source)
2. **CDC Ingestion** — Airflow triggers a Databricks CDC job that captures only changed rows into bronze
3. **Bronze → Silver_T** — dbt incrementally deduplicates and cleanses each source table
4. **Silver_T → Silver_B** — dbt joins all silver tables into a single wide OBT (One Big Table) using a Jinja-driven metadata config
5. **Silver_B → Gold** — dbt snapshots build SCD2 dimension history; `fact_orders` joins each dimension at the correct point in time
6. **Quality Gates** — dbt tests run between every layer; a failed test halts the pipeline before bad data reaches gold

---

## Data Flow — Medallion Architecture

<p align="center">
  <img src="docs/images/02_medallion_flow.png" alt="Medallion Architecture" width="100%"/>
</p>

| Layer | Purpose | Materialization | Key Technique |
|-------|---------|----------------|---------------|
| **Bronze** | Raw CDC copy, full change history | Table (Databricks) | Change Data Capture from Postgres |
| **Silver_T** | Deduplicated, type-casted, one model per source table | Incremental | `WHERE updated_timestamp > last_seen` watermark |
| **Silver_B** | Wide denormalized join across all silver_t tables | Table | Jinja `configs` list generates SELECT + JOIN chain |
| **Gold (dims)** | SCD2 dimension snapshots with full change history | dbt Snapshot | `dbt_valid_from` / `dbt_valid_to` versioning |
| **Gold (fact)** | Order-line grain fact table, point-in-time joined | Table | `order_timestamp BETWEEN dbt_valid_from AND dbt_valid_to` |

**Databricks Lakeflow Pipeline — completed CDC ingestion run:**

![CDC Pipeline Run](docs/images/cdc_pipeline_screenshot.png)

---

## Pipeline Orchestration — Airflow DAG

A single DAG (`orchestrate`) chains every step, with **dbt tests acting as circuit breakers** between layers — a failed test stops the pipeline before bad data flows downstream.

<p align="center">
  <img src="docs/images/03_dag_orchestration.png" alt="Airflow DAG" width="100%"/>
</p>

| Task | Type | What It Does |
|------|------|-------------|
| `ingest_cdc` | Python (databricks-sdk) | Triggers the Databricks CDC job, polls until complete |
| `clean_target` | Bash | Removes stale dbt artifacts (`target/`, `logs/`) |
| `source_freshness` | Bash | `dbt source freshness` — checks bronze data recency |
| `silver_technical` | Bash | `dbt run --select silver_t` — incremental cleanse |
| `silver_technical_tests` | Bash | `dbt test --select silver_t` — **circuit breaker** |
| `silver_business` | Bash | `dbt run --select silver_b` — builds OBT |
| `silver_business_tests` | Bash | `dbt test --select silver_b` — **circuit breaker** |
| `gold_ephemeral` | Bash | Ephemeral models (compiled inline, no physical table) |
| `gold_dimensions` | Bash | `dbt snapshot` — SCD2 dimension versioning |
| `gold_facts` | Bash | `dbt run --select gold.fact` — builds `fact_orders` |

**DAG graph — the full ingest → transform → test → build chain:**

![DAG graph](<images/Screenshot 2026-08-18 113801.png>)

**A completed run — every task green, zero failures:**

![Successful DAG run](<images/Screenshot 2026-08-18 113356.png>)

---

## Star Schema — Gold Layer

The gold layer produces a classic **star schema**: one fact table surrounded by SCD2 dimension tables, joined by surrogate keys at the correct point in time.

<p align="center">
  <img src="docs/images/04_star_schema.png" alt="Star Schema" width="100%"/>
</p>

| Table | Type | Grain | Key Columns |
|-------|------|-------|------------|
| **fact_orders** | Fact | One row per order line item | `order_item_id`, `customer_sk`, `product_sk`, `store_sk`, `employee_sk`, measures + quality flags |
| **dim_customers** | SCD2 Dimension | One row per customer per version | `customer_id`, name, city, province, `dbt_valid_from/to` |
| **dim_products** | SCD2 Dimension | One row per product per version | `product_id`, name, category, brand, price, `dbt_valid_from/to` |
| **dim_stores** | SCD2 Dimension | One row per store per version | `store_id`, name, city, province, `dbt_valid_from/to` |
| **dim_employees** | SCD2 Dimension | One row per employee per version | `employee_id`, name, job_title, salary, `dbt_valid_from/to` |
| **dim_orders** | SCD2 Dimension | One row per order per version | `order_id`, status, payment_method, `dbt_valid_from/to` |

**Unity Catalog — gold layer with all star schema tables:**

![Unity Catalog Gold Tables](docs/images/catalog_gold_tables_screenshot.png)

---

## SCD2 — Why Point-in-Time Joins Matter

A customer who moves cities should have their old orders attributed to their old city, not their current one. This pipeline handles that correctly.

<p align="center">
  <img src="docs/images/05_scd2_mechanism.png" alt="SCD2 Mechanism" width="100%"/>
</p>

Every `fact_orders` row joins each dimension on `order_timestamp BETWEEN dbt_valid_from AND dbt_valid_to` — not against current-state dimensions. The [`learning_lab/`](./learning_lab) exercises let you push a real customer change through the pipeline and verify this behavior end-to-end.

**SCD2 in action — customer 522 with three historical versions:**

![SCD2 Customer History](docs/images/scd2_history_screenshot.png)

---

## dbt Model Lineage

<p align="center">
  <img src="docs/images/06_dbt_lineage.png" alt="dbt Model Lineage" width="100%"/>
</p>

---

## What's Non-Trivial Here

Beyond the standard medallion pattern, this pipeline includes several features that go deeper:

- **A data-quality reconciliation flag on the fact table** — `is_line_amount_reconciled` in [`fact_orders.sql`](./DBT_BE_1/models/gold/fact/fact_orders.sql) checks that `line_amount = round(quantity * unit_price, 2)` at every row, surfacing inconsistencies as a queryable column instead of a one-off audit.

- **Point-in-time dimension joins, not current-state joins** — every fact row joins each `dim_*` SCD2 snapshot on `order_timestamp BETWEEN dbt_valid_from AND dbt_valid_to`. A warn-severity test ([`test_fact_orders_dimension_match.sql`](./DBT_BE_1/tests/test_fact_orders_dimension_match.sql)) watches for unmatched rows.

- **A metaprogrammed join layer** — [`obt_b.sql`](./DBT_BE_1/models/silver_b/obt_b.sql) builds the One Big Table join from a Jinja `configs` list (table, columns, alias, join condition per source). Adding a new source table is a config entry, not a hand-written join.

- **A real incident, fixed at the source** — a manual `UPDATE` during testing used a timestamp equal to a prior value, and the change got silently dropped by the incremental watermark. Fixed with a `BEFORE UPDATE` trigger (`raw.set_updated_timestamp` in [`create_schema_tables.py`](./schema_table_creation/create_schema_tables.py)) that overwrites `updated_timestamp` with `clock_timestamp()` on every update — no caller can get it wrong again.

- **Business flags computed once** — `is_return`, `is_cancelled`, `is_completed` are derived from `order_status` directly on `fact_orders`, so every BI tool downstream reads the same boolean.

- **Circuit-breaker DAG** — dbt tests run between layers, and a failure halts the chain rather than letting bad data reach gold.

---

## Docker Compose Stack

<p align="center">
  <img src="docs/images/07_docker_stack.png" alt="Docker Compose Stack" width="100%"/>
</p>

**The full stack running (scheduler, workers, triggerer, API server, Postgres, Redis):**

![Docker containers](<images/Screenshot 2026-08-18 113713.png>)

---

## Repo Structure

```
├── dags/
│   └── orchestrate.py              # Airflow DAG — full pipeline chain
├── DBT_BE_1/                       # dbt project
│   ├── models/
│   │   ├── source/                 # Bronze source definitions (sources.yml)
│   │   ├── silver_t/               # Technical cleanse (one model per source table, incremental)
│   │   ├── silver_b/               # Business layer — obt_b (Jinja-driven wide join)
│   │   └── gold/
│   │       ├── ephemeral/          # Virtual models feeding SCD2 snapshots
│   │       └── fact/               # fact_orders — point-in-time joined to every dim_*
│   ├── snapshots/                  # SCD2 dimension snapshots (dim_customers, dim_products, ...)
│   ├── tests/                      # Custom data tests (dimension-match, OBT sanity)
│   ├── macros/                     # Custom schema macro
│   └── analyses/                   # Ad-hoc validation queries
├── schema_table_creation/          # Scripts to create raw Postgres schema + load CSVs
├── walmart_dataset/                # Seed CSVs + raw DDL
├── learning_lab/                   # Hands-on SCD2 exercises — push real changes through every layer
├── config/                         # Airflow config mounted into containers
├── docker-compose.yaml             # Full Airflow stack (API server, scheduler, worker, triggerer, Redis, Postgres)
├── Dockerfile                      # Custom Airflow image with dbt + databricks-sdk
├── PIPELINE_EXPLAINED.md           # Plain-English stage-by-stage walkthrough
└── docs/images/                    # Architecture & flow diagrams
```

---

## Running It Locally

1. Copy `.env.example` to `.env` and fill in your Postgres connection string, Databricks host/token/HTTP path, and CDC job ID.
2. Seed the source system:
   ```bash
   python schema_table_creation/create_schema_tables.py
   python schema_table_creation/load_data_to_db.py
   ```
3. Start the stack:
   ```bash
   docker compose up airflow-init
   docker compose up
   ```
4. Open the Airflow UI at `localhost:8080` and trigger the `orchestrate` DAG.
5. Want to see the pipeline react to a real data change? Walk through [`learning_lab/README.md`](./learning_lab/README.md).

---

## Known Limitations

- **Soft deletes aren't special-cased.** Setting `is_active = 'N'` on a product flows through as an ordinary SCD2 change — nothing flags "this product was discontinued."
- **No task retries or failure alerting in Airflow.** A transient failure fails the whole DAG run instead of retrying; failures are only visible in the Airflow UI.
- **`gold_ephemeral` task is a harmless no-op** — ephemeral models never materialize via `dbt run` anyway.

## What's Next

- Wire up alerting (`on_failure_callback`) and retries on the Airflow DAG.
- Add an explicit `is_discontinued` flag for soft-deleted dimension rows.
- Broaden test coverage (row-count parity between silver_t and its source).
- A consumption-layer dashboard on top of `fact_orders` + the `dim_*` snapshots.

---

## Resume Summary

> Designed and built an end-to-end batch data pipeline ingesting retail sales data from PostgreSQL via Change Data Capture into a Databricks medallion lakehouse (bronze/silver/gold), transformed with dbt and orchestrated by Apache Airflow in Docker Compose. Implemented SCD2 dimension snapshots with point-in-time fact-dimension joins, a Jinja-driven metadata join layer, watermark-based incremental processing with a Postgres trigger to guarantee monotonic timestamps, and a circuit-breaker DAG where dbt tests gate each layer — producing a star schema with row-level data-quality reconciliation flags.
