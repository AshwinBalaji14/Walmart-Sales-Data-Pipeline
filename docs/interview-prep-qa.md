# Interview Prep — Q&A Cheat Sheet

Quick-reference answers for the questions most likely to come up when discussing this project in a data engineering interview. Read these before an interview to refresh your memory on design decisions and tradeoffs.

---

## Architecture & Design

**Q: Walk me through the architecture in one sentence.**

Data flows from a PostgreSQL source system through CDC into a Databricks lakehouse (bronze → silver_t → silver_b → gold), transformed by dbt, orchestrated by Airflow in Docker Compose, producing a star schema with SCD2 dimensions and point-in-time fact joins.

**Q: Why a medallion architecture instead of ETL straight to a star schema?**

Each layer has a clear purpose: bronze is the safety net (raw, append-only history), silver_t makes individual tables trustworthy (deduplicated, type-casted, incremental), silver_b pre-computes the cross-table join once, and gold produces the final analytics shape. If a bug corrupts gold, you can always rebuild from bronze without going back to the source system.

**Q: Why two silver layers (silver_t and silver_b)?**

"Make this data trustworthy" and "combine it with other tables" are different concerns. silver_t handles dedup, type casting, and incremental logic per table — reusable for any downstream need. silver_b (the OBT) is specifically about assembling the full join for the gold layer. Keeping them separate means a data quality issue in one table is debuggable without digging through a giant join.

**Q: Why join everything into an OBT and then split it back into fact + dimensions?**

The OBT lets you compute business logic that spans multiple tables in one place. But a flat OBT can't support SCD2 history (it's always current-state) and forces every query to scan every column. The fact + dimension split enables SCD2 per entity and is the shape BI tools expect (star schema).

---

## CDC & Incremental Processing

**Q: How does CDC work in this pipeline?**

Airflow's `ingest_cdc` task triggers a Databricks job via the `databricks-sdk` that captures only changed rows from the PostgreSQL source into bronze Delta tables. It polls the job until completion before allowing the pipeline to continue.

**Q: How does incremental processing work in silver_t?**

Each silver_t model uses dbt's `is_incremental()` macro with a watermark: `WHERE updated_timestamp > (SELECT MAX(updated_timestamp) FROM {{ this }})`. Only rows that changed since the last run are processed.

**Q: You mentioned a bug with the watermark — what happened?**

A manual `UPDATE` during testing used a timestamp equal to a value already seen by the incremental connector. The change got silently dropped — no error, the row just never updated downstream. The fix was a `BEFORE UPDATE` trigger on every raw table (`raw.set_updated_timestamp`) that always overwrites `updated_timestamp` with `clock_timestamp()` — microsecond precision, monotonically increasing, no caller can get it wrong.

**Q: Why fix it at the source (Postgres trigger) instead of handling it in dbt?**

The root cause was bad data entering the system, not a transformation problem. Fixing it in dbt would mean every downstream consumer needs to handle the edge case. Fixing it at the source means no consumer — dbt, CDC, or anything else — can ever see a non-monotonic timestamp again. Fix problems where they originate.

---

## SCD2 & Star Schema

**Q: What is SCD2 and why did you implement it?**

SCD2 (Slowly Changing Dimension, Type 2) keeps full history of dimension changes instead of overwriting. When a customer moves from Mumbai to Chennai, both versions are stored with `dbt_valid_from` and `dbt_valid_to` timestamps. This matters because reports that slice historical data by customer city would otherwise attribute old orders to the new city — silently wrong, with no error.

**Q: How do the point-in-time joins work?**

`fact_orders` joins each `dim_*` SCD2 table on `order_timestamp BETWEEN dbt_valid_from AND dbt_valid_to` instead of a plain foreign key join. This ensures each order is attributed to the version of the customer/product/store that was active *when the order happened*, not the current version.

**Q: What happens if a dimension version doesn't exist for an order's timestamp?**

The join is a `LEFT JOIN`, so the fact row gets `NULL` for that dimension's surrogate key. A warn-severity test (`test_fact_orders_dimension_match.sql`) watches for these unmatched rows — it won't fail the pipeline but it surfaces the issue.

**Q: What's the grain of fact_orders?**

One row per order line item (`order_item_id`). `total_amount` is an order-header measure that repeats across line items of the same order — you'd `SUM(line_amount)` for revenue, not `SUM(total_amount)`.

---

## dbt Specifics

**Q: Why use dbt instead of raw SQL scripts?**

dbt gives you: automatic dependency ordering via `ref()`, built-in testing (not_null, unique, relationships), incremental models and snapshots as first-class features instead of hand-written MERGE statements, and documentation/lineage for free. Removing dbt wouldn't make the pipeline impossible — just far more manual and fragile.

**Q: Explain the Jinja-driven OBT join in obt_b.sql.**

Instead of hardcoding a 6-table join with hand-written SELECT and LEFT JOIN clauses, `obt_b.sql` defines a `configs` list where each entry specifies the table, columns, alias, and join condition. A Jinja loop generates both the SELECT (all columns from all configs) and the FROM/LEFT JOIN chain. Adding a new source table is a config entry, not a hand-copied join block.

**Q: What are ephemeral models and why use them?**

Ephemeral is a dbt materialization that creates no physical table — the SQL is inlined as a CTE wherever it's referenced. Used here to shape "just the customer columns from the OBT" as input to `dbt snapshot`, without storing another physical copy of customer data.

**Q: What tests do you have?**

- `not_null` / `unique` on primary keys in silver_t
- `relationships` tests on fact_orders surrogate keys pointing to dim_* tables
- `test_fact_orders_dimension_match.sql` — warn-severity test for unmatched point-in-time joins
- `test_obt.sql` — OBT sanity check
- dbt source freshness check on bronze tables

---

## Airflow & Orchestration

**Q: Why Airflow instead of a simpler scheduler?**

The pipeline has real dependencies: CDC must finish before dbt starts, tests must pass before the next layer begins. Airflow's DAG model expresses these as explicit task dependencies with configurable trigger rules. A cron job can't gate downstream work on upstream test results.

**Q: What happens when a dbt test fails mid-pipeline?**

The DAG stops. Airflow's default trigger rule is `all_success` — a task only runs if every upstream dependency succeeded. So if `silver_technical_tests` fails, `silver_business` and everything after it do not run. This is intentional: a circuit breaker that prevents bad data from reaching gold.

**Q: Why CeleryExecutor instead of LocalExecutor?**

CeleryExecutor distributes tasks across worker processes via Redis, which is closer to a production setup. LocalExecutor would work for this scale but doesn't demonstrate the distributed execution pattern.

**Q: Why Docker Compose?**

Reproducibility. The entire stack (Airflow API server, scheduler, worker, triggerer, DAG processor, Postgres, Redis) runs with `docker compose up`. No manual installation, no "works on my machine" — anyone can clone and run it.

---

## Data Quality

**Q: How do you handle data quality?**

At three levels:
1. **Schema-level**: dbt tests (not_null, unique, relationships) run between every layer — a failure halts the pipeline.
2. **Row-level**: `is_line_amount_reconciled` on `fact_orders` checks that `line_amount = round(quantity * unit_price, 2)` at every row — a queryable flag, not just a test.
3. **Source-level**: The Postgres trigger guarantees monotonic `updated_timestamp` — prevents the class of bug where incremental processing silently drops changes.

**Q: What's the `is_line_amount_reconciled` flag?**

A boolean on every `fact_orders` row: `(line_amount = round(quantity * unit_price, 2))`. It asserts internal consistency at the grain where it can be checked (the line item), surfacing the answer as a column any dashboard can filter on — not a one-off audit query you have to remember to run.

---

## Known Limitations (Be Ready to Discuss These)

**Q: What would you improve?**

1. **Alerting** — No `on_failure_callback` on the DAG. A 2am failure is invisible until someone checks the UI.
2. **Retries** — No task retries configured. A network blip fails the whole run instead of retrying.
3. **Soft deletes** — `is_active = 'N'` flows through as an ordinary SCD2 change with no special handling.
4. **Dashboard** — The star schema exists but there's no consumption-layer dashboard on top of it yet.

---

## If Asked How You Built It

Be straightforward: you built this hands-on, end to end — implementing each layer, verifying it worked against real data mutations (the `learning_lab/` exercises prove this), and extending it beyond the standard pattern with features like point-in-time joins, row-level reconciliation flags, and the Postgres timestamp trigger. That's a legitimate and thorough way to build deep understanding of the data engineering stack.
