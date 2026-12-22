"""
File 2: Load CSV Data
Truncates every raw table (child tables first, for FK safety) and reloads
all CSV files from walmart_dataset/data/ into the 'raw' schema using
PostgreSQL COPY (via psycopg cursor.copy) — all inside one transaction, so a
failure partway through leaves the tables exactly as they were, never half
loaded.
"""

import os
from pathlib import Path
import psycopg
from dotenv import load_dotenv
import time 
# ── Load connection string from .env ──
load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
DATABASE_URL = os.getenv("POSTGRES_CONNECTION_URL")
print(DATABASE_URL)
# ── Paths & table mapping ──
DATA_DIR = Path(__file__).resolve().parent.parent / "walmart_dataset" / "data"

# Order matters for loading: parent tables before child tables (FK safety).
CSV_TO_TABLE = {
    "customers.csv":    "raw.customers",
    "stores.csv":       "raw.stores",
    "products.csv":     "raw.products",
    "employees.csv":    "raw.employees",
    "orders.csv":       "raw.orders",
    "order_items.csv":  "raw.order_items",
}

# Reverse of load order: child tables before parent tables (FK safety for TRUNCATE).
TRUNCATE_ORDER = list(reversed(CSV_TO_TABLE.values()))


# def truncate_all(conn):
#     """Empty every raw table, child tables first, resetting identities."""
#     with conn.cursor() as cur:
#         print("before truncate" , TRUNCATE_ORDER)
#         cur.execute(f"TRUNCATE TABLE {', '.join(TRUNCATE_ORDER)} RESTART IDENTITY CASCADE")

def truncate_all(conn):
    with conn.cursor() as cur:
        start = time.time()
        print("Starting truncate...")
        cur.execute(
            f"TRUNCATE TABLE {', '.join(TRUNCATE_ORDER)} RESTART IDENTITY CASCADE"
        )
        print(f"Finished truncate in {time.time()-start:.2f} sec")


def load_csv(conn, csv_path: Path, table_name: str):
    """Load a single CSV file into a table using COPY."""
    copy_sql = f"COPY {table_name} FROM STDIN WITH (FORMAT CSV, HEADER TRUE)"

    with conn.cursor() as cur:
        with cur.copy(copy_sql) as copy:
            with open(csv_path, "r", encoding="utf-8") as f:
                while chunk := f.read(8192):
                    copy.write(chunk)


def main():
    print("Connecting to database...")
    conn = psycopg.connect(DATABASE_URL)

    try:
        print(f"Truncating {len(TRUNCATE_ORDER)} raw tables...")
        truncate_all(conn)
        print("truncate done")
        for csv_file, table_name in CSV_TO_TABLE.items():
            csv_path = DATA_DIR / csv_file
            if not csv_path.exists():
                raise FileNotFoundError(f"{csv_path} not found")

            print(f"  Loading {csv_file} → {table_name} ...", end=" ")
            load_csv(conn, csv_path, table_name)
            print("✓")

        conn.commit()
        print("\n✓ Raw schema truncated and reloaded successfully!")
    except Exception as e:
        conn.rollback()
        print(f"\n✗ Load failed, rolled back — raw tables left untouched: {e}")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
