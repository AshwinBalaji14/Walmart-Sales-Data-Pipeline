"""
File 1: Create Schema & Tables
Creates the 'raw' schema and all Walmart tables inside it.
"""

import psycopg
from dotenv import load_dotenv
import os

# ── Load connection string from .env ──
load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
DATABASE_URL = os.getenv("POSTGRES_CONNECTION_URL")

# ── DDL: Schema + Tables ──
DDL_SQL = """
-- Create schema
CREATE SCHEMA IF NOT EXISTS raw;

-- Customers
CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id    BIGINT PRIMARY KEY,
    first_name     VARCHAR(100),
    last_name      VARCHAR(100),
    email          VARCHAR(255),
    phone          VARCHAR(50),
    city           VARCHAR(100),
    province       VARCHAR(100),
    country        VARCHAR(100),
    created_timestamp  TIMESTAMP,
    updated_timestamp  TIMESTAMP,
    is_active      CHAR(1)
);

-- Stores
CREATE TABLE IF NOT EXISTS raw.stores (
    store_id       BIGINT PRIMARY KEY,
    store_name     VARCHAR(255),
    city           VARCHAR(100),
    province       VARCHAR(100),
    country        VARCHAR(100),
    created_timestamp  TIMESTAMP,
    updated_timestamp  TIMESTAMP,
    is_active      CHAR(1)
);

-- Products
CREATE TABLE IF NOT EXISTS raw.products (
    product_id     BIGINT PRIMARY KEY,
    product_name   VARCHAR(255),
    category       VARCHAR(100),
brand          VARCHAR(100),
    price          NUMERIC(10,2),
    created_timestamp  TIMESTAMP,
    updated_timestamp  TIMESTAMP,
    is_active      CHAR(1)
);

-- Employees
CREATE TABLE IF NOT EXISTS raw.employees (
    employee_id    BIGINT PRIMARY KEY,
    store_id       BIGINT,
    first_name     VARCHAR(100),
    last_name      VARCHAR(100),
    email          VARCHAR(255),
    job_title      VARCHAR(100),
    salary         NUMERIC(10,2),
    created_timestamp  TIMESTAMP,
    updated_timestamp  TIMESTAMP,
    is_active      CHAR(1)
);

-- Orders
CREATE TABLE IF NOT EXISTS raw.orders (
    order_id       BIGINT PRIMARY KEY,
    customer_id    BIGINT,
    store_id       BIGINT,
    order_timestamp    TIMESTAMP,
    payment_method VARCHAR(50),
    order_status   VARCHAR(50),
    total_amount   NUMERIC(12,2),
    created_timestamp  TIMESTAMP,
    updated_timestamp  TIMESTAMP,
    is_active      CHAR(1)
);

-- Order Items
CREATE TABLE IF NOT EXISTS raw.order_items (
    order_item_id  BIGINT PRIMARY KEY,
    order_id       BIGINT,
    product_id     BIGINT,
    quantity       INT,
    unit_price     NUMERIC(10,2),
    line_amount    NUMERIC(12,2),
    created_timestamp  TIMESTAMP,
    updated_timestamp  TIMESTAMP,
    is_active      CHAR(1)
);

-- ── updated_timestamp trigger ──
-- The CDC/incremental layers (bronze connector, silver_t) use updated_timestamp
-- as a high-water-mark cursor: they only pick up rows where updated_timestamp is
-- STRICTLY GREATER than the highest value already seen. If a caller sets this
-- column by hand (or leaves it coarse/date-only), two updates can end up with an
-- equal or out-of-order value and the second one gets silently skipped downstream
-- — see the customer_id=522 incident where a manual UPDATE used a timestamp
-- earlier than a prior (test) value already ingested into bronze.
--
-- Fix: never trust the caller to supply this column. A BEFORE UPDATE trigger
-- overwrites it with clock_timestamp() (microsecond precision, monotonically
-- increasing) on every update, on every raw table, no exceptions.
CREATE OR REPLACE FUNCTION raw.set_updated_timestamp()
RETURNS TRIGGER AS $trigger$
BEGIN
    NEW.updated_timestamp := clock_timestamp();
    RETURN NEW;
END;
$trigger$ LANGUAGE plpgsql;
"""

TRIGGER_TABLES = ("customers", "stores", "products", "employees", "orders", "order_items")

TRIGGER_SQL = "\n".join(
    f"""
DROP TRIGGER IF EXISTS trg_set_updated_timestamp ON raw.{table};
CREATE TRIGGER trg_set_updated_timestamp
BEFORE UPDATE ON raw.{table}
FOR EACH ROW EXECUTE FUNCTION raw.set_updated_timestamp();
"""
    for table in TRIGGER_TABLES
)


def main():
    print("Connecting to database...")
    conn = psycopg.connect(DATABASE_URL)

    with conn.cursor() as cur:
        cur.execute(DDL_SQL)
        cur.execute(TRIGGER_SQL)

    conn.commit()
    conn.close()
    print("✓ Schema 'raw' and all tables created successfully.")
    print("✓ updated_timestamp trigger installed on all raw tables.")


if __name__ == "__main__":
    main()
