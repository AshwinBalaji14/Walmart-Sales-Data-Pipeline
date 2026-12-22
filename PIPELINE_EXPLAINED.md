# How This Pipeline Works — Plain-English Walkthrough

This doc exists so you (or anyone on the team, including someone brand new to data
engineering) can look at this repo and understand **why every piece exists**, not just
what command runs it. Read it top to bottom — each stage builds on the one before it.

Every new term is defined the first time it's used.

---

## The big picture, in one sentence

Data starts messy and scattered across many source tables → we copy it into the
warehouse untouched (**bronze**) → we clean and combine it (**silver**) → we reshape it
into the final form that reports and dashboards actually query (**gold**). This is called
a **medallion architecture** (bronze/silver/gold = the "medals," each one more refined
than the last).

```
CSV files            Postgres "raw"         Databricks           dbt transformations
(pretend source) ──▶ (simulated source ──▶  bronze          ──▶  silver_t ──▶ silver_b ──▶ gold
                       system / OLTP DB)     (raw copy,           (technical   (one big    (fact +
                                              full history)        cleanup)     table)      dimensions)
```

Two tools are doing two very different jobs here, and mixing them up is the #1 source of
confusion:

- **Airflow** = the *scheduler / traffic cop*. It decides *when* things run and *in what
  order*, and it runs shell commands. It does not know anything about SQL or tables.
- **dbt** = the *transformation engine*. It only runs *inside* the warehouse, turning SQL
  files into tables/views, in the right dependency order. It doesn't move data between
  systems and doesn't schedule anything by itself.

Airflow is the conductor; dbt is one of the musicians it points at. (The Databricks CDC
job is another musician it points at, earlier in the piece.)

---

## Stage 1: CSV → Postgres "raw" schema

**Files:** `schema_table_creation/create_schema_tables.py`, `load_data_to_db.py`

In real life, Walmart's app (checkout, store systems, HR) writes to a live operational
database as customers place orders, employees get hired, etc. We don't have access to
that real system for this project, so we **simulate** it: the CSVs in
`walmart_dataset/data/` stand in for "what the source system currently contains," and we
load them into a Postgres database (`raw` schema) to act as that pretend source system.

This kind of database — optimized for many small reads/writes of individual records — is
called **OLTP** (Online Transaction Processing). It's *normalized*: customers, orders,
products, and order_items are separate tables linked by IDs, because that's efficient for
an application to update one record at a time without duplicating data.

**Why this stage exists:** every pipeline needs a starting point. This is ours.

---

## Stage 2: Source → Databricks bronze (via CDC)

**Files:** `dags/orchestrate.py` (`ingest_cdc` task), the Databricks job itself (external
to this repo — Airflow just triggers it and waits).

Now we need to get that data from Postgres into Databricks, where all our analytics will
happen. The naive way: every night, copy the *entire* customers/orders/products tables
over again. At Walmart's real scale (millions of rows, many tables) that's slow,
expensive, and — worse — it can't tell you *what changed*. If a customer updated their
phone number, a full copy just silently overwrites the old value; you'd have no idea a
change even happened.

**CDC (Change Data Capture)** solves this: instead of re-copying everything, it watches
the source database for inserts, updates, and deletes and captures *only those events*,
continuously or on each run. This is exactly what "the CDC job" in `orchestrate.py` is
doing — Airflow's `ingest_cdc` task triggers a Databricks job that performs this capture,
then polls until that job finishes before letting the pipeline continue.

The result lands in the **bronze layer** (`walmart.bronze.*` tables, organized in
Databricks' **Unity Catalog** — think of a catalog as a folder structure with
permissions: `catalog.schema.table`, e.g. `walmart.bronze.orders`).

**What bronze is:** an as-close-to-raw-as-possible copy of the source, including the
history of changes, not just the current snapshot.

**Why keep a bronze layer at all, instead of jumping straight to something clean?**
Two reasons:
1. **It's your safety net.** If a bug in your cleaning logic corrupts silver/gold data,
   you can always rebuild from bronze, because bronze is untouched. If you went straight
   from the source to a cleaned table, a mistake would be unrecoverable without going
   back to the source system — which might not even keep history the way bronze does.
2. **It preserves history that the source system may not.** The source system typically
   only shows you the *current* state of a row. Bronze, fed by CDC, can retain the fact
   that "this row changed on this date," which later layers (dimension snapshots) depend
   on.

---

## Stage 3: Bronze → Silver Technical (`silver_t`)

**Files:** `DBT_BE_1/models/silver_t/*.sql`

This is where **dbt** starts doing work. `silver_t` has one model per source table
(`customers_t`, `orders_t`, `products_t`, ...) — still separate, still shaped like the
source.

**So what does it actually do, if the shape doesn't change?** It's a *trust and
efficiency* layer, not a *reshaping* layer:
- **Deduplication / "keep latest":** CDC can redeliver the same change more than once
  (retries, replays). `silver_t` is responsible for making sure each table has exactly
  one row per entity, reflecting the latest known state.
- **Incremental processing:** look at `orders_t.sql` — it only processes rows where
  `updated_timestamp` is newer than what's already been processed
  (`{% if is_incremental() %}`). This means a daily run doesn't reprocess millions of old
  rows, only what changed — much faster and cheaper than a full rebuild every time.
- **Type casting / basic standardization:** making sure a column that should be a
  timestamp is actually a timestamp, etc.
- **Audit columns:** `processed_at` records when *our pipeline* touched the row, separate
  from when the *source* last updated it — useful for debugging "why does this row look
  wrong" later.

**Why not skip straight from bronze to the joined/business table?** Because "make this
data trustworthy" and "combine it with other tables for a business purpose" are two
different concerns, and mixing them makes both harder to debug. If someone downstream
asks "why is this customer's email null," you want to check one small, well-defined
layer (`customers_t`) — not dig through a giant join. Keeping `silver_t` separate also
means *other* future use cases (not just the OBT) can reuse these clean, deduplicated
tables directly.

---

## Stage 4: Silver Technical → Silver Business (`silver_b` / `obt_b`)

**Files:** `DBT_BE_1/models/silver_b/obt_b.sql`

`obt_b` stands for **One Big Table**. It takes every `silver_t` table (orders, customers,
order_items, products, employees, stores) and joins them all together into a single wide
table.

**Why join everything into one table?** The source system normalizes data (separate
tables) because that's efficient for an *application* writing one record at a time. But
for *analytics* — "what were total sales by store last month" — repeatedly joining six
tables in every single query is slow and repetitive. The OBT pre-computes that join
**once**, so:
- Business logic that needs context from multiple tables (e.g. "is this a valid line
  item," "what category did this order belong to") can be written in one place, with
  everything already available.
- Downstream models (gold layer) don't each need to re-derive the same joins.

This kind of database shape/workload — few large tables, big scans, heavy joins/
aggregations for reporting — is called **OLAP** (Online Analytical Processing), as
opposed to the OLTP shape we started with in Stage 1. The whole pipeline is essentially
"take OLTP-shaped data and reshape it into OLAP-shaped data."

**"But we're storing the same data twice — bronze/silver_t and now silver_b — what's the
point?"** This is the right question to ask, and the answer is: each layer answers a
different question cheaply, at the cost of some duplicate storage (which is cheap in a
modern warehouse — compute and correctness are the expensive things, not disk).
- `silver_t.customers_t` answers "what do we know about this customer" — reusable
  anywhere.
- `silver_b.obt_b` answers "everything about this order, fully assembled" — a staging
  step for the next layer.
- Neither is meant to be the *final* answer users query — that's gold.

---

## Stage 5: Gold layer — ephemeral models, snapshots (dimensions), and the fact table

**Files:** `DBT_BE_1/models/gold/ephemeral/*.sql`, `DBT_BE_1/snapshots/*.yml`,
`DBT_BE_1/models/gold/fact/fact_orders.sql`

This is the layer that's actually meant to be queried by dashboards and analysts. It's
also where the OBT gets **split back apart** — which seems backwards ("why join
everything, just to split it again?"), so let's walk through *why*, piece by piece.

### 5a. Ephemeral models (`eph_customers`, `eph_products`, ...)

**"Ephemeral" is a dbt materialization type** — it means dbt does **not** create a real
table or view for this model in the warehouse at all. Instead, whenever something else
references it, dbt copies its SQL inline (like a CTE) at query/build time. It exists only
as a step of logic, never as stored data.

**Purpose:** the OBT has everything glued together. To build a clean *customers*
dimension, we need to pull just the customer-related columns back out — but we don't
want to pay to store yet another physical copy of customer data (we already have
`customers_t`, and we're about to store it *again* properly in the snapshot in step 5b).
So `eph_customers` exists purely to shape "just the customer columns, from the fully
joined view" as an input, without adding another stored table to maintain.

### 5b. Snapshots (`dim_customers`, `dim_products`, `dim_stores`, `dim_employees`,
`dim_orders`)

This is the most important concept in the whole pipeline, so here's a concrete example.

> Say customer Ashwin lives in Mumbai and places an order on Jan 1st. In March, Ashwin
> moves to Chennai and updates their profile.
>
> If we only ever stored the *current* customer row, by the time someone runs a report in
> April asking "which city generated the most orders in January," Ashwin's January order
> would incorrectly get counted under Chennai — because that's their city *now*, even
> though they were in Mumbai *when the order happened*. The report would be wrong, and
> nobody would notice, because nothing looks broken.

**`dbt snapshot`** solves exactly this. Every time it runs, it compares the current state
(from the ephemeral model) against what's already stored. If a tracked column changed
(here, based on `updated_timestamp`), it doesn't overwrite the old row — it:
- closes out the old row by setting `dbt_valid_to` to "now,"
- inserts a *new* row with `dbt_valid_from = now` and `dbt_valid_to = 9999-12-31`
  (meaning "currently valid").

So the table ends up with **both** the Mumbai version (valid Jan–March) and the Chennai
version (valid March–onward) of Ashwin, as two separate rows. This technique is called
**SCD Type 2** (Slowly Changing Dimension, Type 2 — "keep full history instead of
overwriting"). It's a standard, industry-recognized pattern — if you mention "SCD2" in an
interview, this is what it means.

**Why does this matter enough to build?** Any report that slices historical numbers by a
"who/what/where" attribute (customer city, product category, employee's store) is only
correct if it can look up what that attribute *was at the time*, not what it is *today*.

### 5c. The fact table (`fact_orders`)

**"Fact" = a measurable business event** — here, an order (or order line) happening, with
numbers attached (quantity, price, total amount). A fact table is deliberately narrow: IDs
that point to dimensions, plus numeric measures. It does **not** repeat descriptive text
like customer names or product categories — that description lives in the dimension
tables (5b), which the fact table is supposed to reference by ID.

This combination — one fact table in the middle, dimension tables around it, joined by
ID — is called a **star schema**. It's the standard shape analytics tools (Power BI,
Tableau, Looker) expect, because it lets someone slice the same facts by any dimension
("sales by store," "sales by product category," "sales by customer region") without the
underlying model changing.

**So why join everything (OBT) and then split it again (fact + dims)?** Because each step
needs the *other* step's output:
- You need the full join (OBT) to compute business logic that spans multiple tables in
  one place.
- You then deliberately re-separate into fact + dimensions because *that's* the shape
  that (a) supports SCD2 history per dimension and (b) is fast and intuitive for BI tools
  to query. A giant flat OBT can't do either well — it has no concept of "this attribute
  was different in the past," and it forces every query to scan every column whether it
  needs it or not.

---

## What is Airflow actually doing, and what happens on failure?

**Files:** `dags/orchestrate.py`

A **DAG** (Directed Acyclic Graph) is just "a list of tasks with dependencies, and no
loops." `orchestrate.py` defines one: `ingest_cdc >> clean_target >> source_freshness >>
silver_technical >> silver_technical_tests >> silver_business >> silver_business_tests >>
gold_ephermeral >> gold_dimensions >> gold_facts`.

Each task is one of:
- A Python function (`ingest_cdc`) — runs Python code directly (talks to the Databricks
  API here).
- A Bash command (`BashOperator` / `@task.bash`) — literally runs a shell command, most of
  which are `dbt run --select ...` or `dbt test --select ...`. Airflow doesn't know or
  care that these are dbt commands — it just runs a shell command and checks the exit
  code.

**"If a task errors, does it stop or continue?"** By default, **it stops** — Airflow's
default rule is that a task only runs if *every* task before it (that it depends on)
succeeded. So if, say, `silver_technical_tests` fails (a dbt test catches bad data),
`silver_business` and everything after it will **not** run. The DAG run as a whole is
marked failed at that point.

This is intentional and important: it's a **circuit breaker**. You don't want gold tables
(and any dashboard reading them) getting rebuilt from silver data that just failed its
own quality tests — that would silently push bad numbers to the business. Stopping the
chain is the pipeline protecting downstream consumers from bad data.

Two things worth flagging as *not yet configured*:
- No **retries** are set on any task — a transient failure (network blip, momentary lock)
  will fail the whole run instead of automatically retrying a couple of times.
- No **failure alerting** — if the DAG fails at 2am, nobody finds out until someone checks
  the Airflow UI. A Slack/email `on_failure_callback` would close that gap.

---

## What is dbt actually for, and why not just run raw SQL scripts?

You could, in theory, write plain `.sql` files and have Airflow run them with `psql`.
People used to do exactly that. dbt exists because that approach breaks down fast once
you have more than a handful of models:

- **Dependency ordering, automatically.** In this repo, `silver_b` depends on every
  `silver_t` model, and `gold` depends on `silver_b`. dbt figures this out itself from
  `{{ ref('...') }}` calls in the SQL and always builds things in the correct order — you
  never have to hand-maintain "run this script before that one."
- **Testing built in.** The `not_null` / `unique` tests in `silver_t/properties.yml` are
  dbt's data-quality framework — no separate tool needed to say "fail the build if this
  column has nulls it shouldn't."
- **Incremental logic and snapshots as first-class features**, instead of hand-writing
  `MERGE` statements yourself for "only process new rows" (Stage 3) or SCD2 history
  tracking (Stage 5b) — both would otherwise be a lot of easy-to-get-wrong SQL to
  maintain by hand.
- **Documentation and lineage** — dbt can generate a visual graph of exactly how data
  flows from source to `fact_orders`, straight from the project's `ref()` calls.
- **It's just SQL, version-controlled**, so changes go through the same review process as
  any other code.

In short: **Airflow decides *when* things run; dbt decides *what* gets built and in what
order, inside the warehouse, with testing and history-tracking built in.** Removing dbt
wouldn't make the pipeline impossible, just far more manual and fragile.

---

## Quick-reference glossary

| Term | Meaning |
|---|---|
| OLTP | Operational database shape (normalized, many small writes) — Stage 1 |
| OLAP | Analytical database shape (denormalized, big reads/joins) — Stage 4 onward |
| CDC | Change Data Capture — copy only what changed, not the whole table, each run |
| Catalog / schema | Databricks' folder structure for tables: `catalog.schema.table` |
| Medallion architecture | Bronze (raw) → Silver (cleaned) → Gold (business-ready) layering |
| Materialization | How dbt physically builds a model: `table`, `view`, `incremental`, `ephemeral`, `snapshot` |
| Ephemeral | A dbt model with no physical table — inlined as a CTE wherever it's referenced |
| Incremental | A dbt model that only processes new/changed rows on each run, not a full rebuild |
| SCD2 | Slowly Changing Dimension, Type 2 — keep full history of a row's changes instead of overwriting |
| Star schema | One fact table + surrounding dimension tables, joined by ID |
| Fact table | Narrow table of measurable events + foreign keys to dimensions |
| Dimension table | Descriptive attributes about a "who/what/where" (customer, product, store) |
| DAG | Directed Acyclic Graph — Airflow's list of tasks + dependencies, no cycles |
| `ref()` | dbt function that lets one model reference another, building the dependency graph |
