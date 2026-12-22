# Learning Lab — change data, re-run the pipeline, watch every layer react

This folder is separate from the real pipeline — nothing in `dags/`, `DBT_BE_1/`,
`schema_table_creation/`, etc. is touched by anything here. It exists so you can make a
real change to the data, push it through the actual pipeline, and query each layer
yourself to see exactly what each one is for — instead of taking the explanation in
[`../PIPELINE_EXPLAINED.md`](../PIPELINE_EXPLAINED.md) on faith.

Do the exercises **in order**. Each one builds on the previous one's data.

## Before you start

- `.env` must be filled in (Postgres connection + Databricks credentials) — same
  requirement as the rest of the project.
- Run scripts from inside `learning_lab/scripts/`, e.g.:
  ```bash
  cd learning_lab/scripts
  python ex1_step1_update_customer_city.py
  ```
- After each script, you need to **re-run the pipeline** before the change is visible
  anywhere past `raw`. Two ways to do that:

  **Fast path (recommended while learning — skip Airflow, run dbt directly):**
  ```bash
  cd DBT_BE_1
  dbt run --select silver_t
  dbt test --select silver_t
  dbt run --select silver_b
  dbt test --select silver_b
  dbt snapshot
  dbt run --select gold/fact
  dbt test --select gold/fact
  ```
  You'll notice this skips `gold_ephermeral` — that task in `orchestrate.py` is a no-op
  (typo aside: `gold/ephermeral` doesn't match the real `gold/ephemeral` folder, but even
  fixed, `dbt run` on an ephemeral-only model does nothing — ephemeral models only ever
  get compiled inline into whatever `ref()`s them, never run standalone). Nothing is lost
  by skipping it.

  You'll also notice this skips `ingest_cdc` and `clean_target`/`source_freshness`. See
  the next point.

- **Your raw Postgres change won't reach `bronze` by itself.** The CDC job that copies
  `raw` → `bronze` runs in Databricks, external to this repo — triggering it is what the
  DAG's `ingest_cdc` task does. Either:
  - trigger just that task from the Airflow UI (`orchestrate` DAG → `ingest_cdc` → Run),
    or
  - re-run the underlying Databricks job manually (whatever `CDC_DATABRICKS_JOB_ID`
    points at) from the Databricks Jobs UI.

  If you're not sure how that job is configured, that's worth finding out — it's the one
  piece of this whole pipeline that isn't dbt or Airflow code you can just read.

  **Full path (see it the "real" way, in the Airflow UI):** just trigger the whole
  `orchestrate` DAG. Slower to iterate with, but useful once, to see your change flow
  through the actual orchestrated run rather than ad hoc dbt commands.

- Query results below assume you're looking at Databricks with catalog `walmart` (matches
  `.env.example`'s `DATABRICKS_CATALOG=walmart` and the catalog hardcoded in
  `obt_b.sql`/the snapshot configs). Adjust if yours differs.

---

## Exercise 1 — SCD2 history (the flagship exercise)

**Goal:** watch a single customer end up with multiple historical versions in
`dim_customers`, and watch `fact_orders` correctly pick a *different* version depending
on when each order happened.

Customer `522` was picked because they already have 5 orders spread from 2026-06-12 to
2026-12-02 — enough spread to land orders on both sides of a change.

1. `python ex1_step1_update_customer_city.py` — moves customer 522 from "Lake Christina"
   to "Chennai," as of 2026-10-20.
2. Re-run the pipeline (see above).
3. Run `../queries/01_raw_postgres.sql`, `03_silver_t.sql`, `05_dim_snapshot_history.sql`,
   `06_fact_point_in_time.sql` — you should now see: raw/silver_t show only "Chennai";
   `dim_customers` shows **two** rows (Lake Christina, valid until 10-20; Chennai, valid
   from 10-20); `fact_orders` shows the three pre-10-20 orders still pointing at the Lake
   Christina version and the post-10-20 order pointing at Chennai.
4. `python ex1_step2_update_customer_city_again.py` — moves them again, to "Bangalore," as
   of 2026-11-15.
5. Re-run the pipeline again.
6. Re-run the same queries — `dim_customers` now has **three** rows, and `fact_orders`
   shows three different cities across the five orders, each correct for when that order
   happened.

**What this proves, tying back to `PIPELINE_EXPLAINED.md`:**
- `raw` / `silver_t` = current-state only, always overwritten. No history.
- `silver_b.obt_b` = also current-state only (it's built from `silver_t`) — query
  `04_silver_b_obt.sql`'s second query and notice every order for customer 522 shows the
  *same* (current) city, regardless of when the order happened. This is exactly why a
  wide join table alone can't answer historical questions correctly.
- `dim_customers` (snapshot) = the only place history actually lives.
- `fact_orders` = the only place that *uses* that history correctly, by joining on
  `order_timestamp BETWEEN dbt_valid_from AND dbt_valid_to` instead of joining to
  "whatever the dimension looks like today."

---

## Exercise 2 — a new order, end-to-end, plus a data-quality flag

**Goal:** trace one brand-new order through every single layer, and deliberately break a
data-quality rule to see the pipeline catch it.

1. `python ex2_insert_new_order.py` — inserts order `10001` (customer 522, status
   `Returned`, dated 2026-12-10 — after both Exercise 1 changes) with two line items: one
   normal, one where `quantity * unit_price` deliberately does **not** match
   `line_amount`.
2. Re-run the pipeline.
3. Walk `order_id = 10001` through every query file in order: `01_raw_postgres.sql` →
   `02_bronze_databricks.sql` → `03_silver_t.sql` → `04_silver_b_obt.sql` →
   `06_fact_point_in_time.sql`. At each step, confirm the row exists and looks right.
4. In `06_fact_point_in_time.sql`, the "Exercise 2" queries should show
   `is_line_amount_reconciled = false` for line 30023 and `true` for line 30022, plus
   `is_return = true` for both (from `order_status = 'Returned'`).
5. Optionally run `dbt test --select fact_orders` from `DBT_BE_1/` — the warn-severity
   `test_fact_orders_dimension_match` won't catch this (it checks dimension matching, not
   reconciliation), but the `is_line_amount_reconciled` column itself is your data-quality
   signal here, queryable directly.

**What this proves:** this is the mechanical trace of Stage 2→5 from
`PIPELINE_EXPLAINED.md` with your own data, plus a look at the measures added in
`fact_orders` beyond plain passthrough columns.

---

## Exercise 3 — find the gap (soft deletes)

**Goal:** deliberately hit a known limitation, so you understand it instead of just being
told about it.

1. `python ex3_deactivate_product.py` — sets product 3's `is_active` to `'N'`.
2. Re-run the pipeline.
3. Run the Exercise 3 queries in `03_silver_t.sql` and `05_dim_snapshot_history.sql`.
4. Notice: `is_active` flips to `'N'` everywhere it's passed through, and `dim_products`
   dutifully creates a new SCD2 version for it — indistinguishable from any other kind of
   update. Nothing anywhere flags "this product was discontinued" as a special case;
   `fact_orders` will happily keep joining to whichever version (active or not) was valid
   at order time, with no `is_active` surfaced on the fact row itself to make that
   visible.

This is a documented known limitation (see the "Known Limitations" section in the main
README). You've now seen exactly what it means in practice, which is a better way to
understand it than reading a one-liner about it.

---

## Resetting

```bash
cd learning_lab/scripts
python reset_exercise_data.py
```

This restores `raw.customers`/`raw.products` to their original CSV values and deletes the
Exercise 2 order, so you can redo the exercises from scratch. Re-run the pipeline
afterward to propagate the reset downstream.

**It deliberately does not delete the extra rows in `dim_customers`/`dim_products`** —
those are history, and erasing them would defeat the point of the exercise. If you want a
completely clean slate (e.g. before showing this to your team), that means dropping and
rebuilding the `gold` schema from scratch, which is a bigger, deliberate action outside
the scope of this lab — worth doing manually if/when you need it, not something to
automate into a "reset" script that could be run by accident.

## Quick reference: what to expect at each layer

| Layer | Table | Shows history? | What you're checking |
|---|---|---|---|
| Raw | `raw.customers` (Postgres) | No | Did my UPDATE/INSERT actually happen? |
| Bronze | `walmart.bronze.customers` | Depends on CDC job config | Did the CDC job pick up the change? |
| Silver technical | `walmart.silver_t.customers_t` | No | Is there exactly one deduplicated row per key? |
| Silver business | `walmart.silver_b.obt_b` | No | Is the join complete? (still current-state only) |
| Gold ephemeral | *(not queryable — no physical table)* | N/A | N/A — it's inlined into the snapshot at build time |
| Gold snapshot | `walmart.gold.dim_customers` | **Yes** | How many versions does this key have, and are the valid_from/valid_to windows right? |
| Gold fact | `walmart.gold.fact_orders` | N/A (references history) | Does each row point at the dimension version that was actually true at `order_timestamp`? |
