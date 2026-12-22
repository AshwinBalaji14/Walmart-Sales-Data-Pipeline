"""
File: Truncate Raw Tables
Deletes all data from every table in the 'raw' schema while
preserving the schema, tables, indexes, and constraints.
"""

import os
import psycopg
from dotenv import load_dotenv

# ── Load connection string from .env ──
load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
DATABASE_URL = os.getenv("POSTGRES_CONNECTION_URL")

TRUNCATE_SQL = """
DO $$
DECLARE
    r RECORD;
BEGIN
    FOR r IN (
        SELECT tablename
        FROM pg_tables
        WHERE schemaname = 'raw'
    )
    LOOP
        EXECUTE format(
            'TRUNCATE TABLE raw.%I RESTART IDENTITY CASCADE',
            r.tablename
        );
    END LOOP;
END $$;
"""


def main():
    print("Connecting to database...")
    conn = psycopg.connect(DATABASE_URL)

    with conn.cursor() as cur:
        print("Truncating all tables in schema 'raw'...")
        cur.execute(TRUNCATE_SQL)

    conn.commit()
    conn.close()

    print("✓ All data deleted successfully.")
    print("✓ Tables, schema, indexes, and constraints were preserved.")
    print("✓ Identity/serial columns were reset.")


if __name__ == "__main__":
    main()