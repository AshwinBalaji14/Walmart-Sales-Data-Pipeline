"""
Exercise 3 — soft delete / is_active, and a real gap in this pipeline.

Sets product 3 ("Use Product") to is_active = 'N', simulating Walmart
discontinuing a product rather than deleting its row (a "soft delete").

Unlike Exercises 1 and 2, this one is here to show you a LIMITATION, not a
feature: silver_t/products_t.sql (and every other silver_t model) has no
logic that treats is_active specially — it passes the column through
unchanged. So after this change + a pipeline re-run:
  - raw.products shows is_active = 'N' for product 3.
  - silver_t.products_t also shows is_active = 'N' — fine so far.
  - dim_products gains a new SCD2 version (because updated_timestamp
    changed) — also fine.
  - BUT: fact_orders keeps joining to whichever dimension version is valid
    at order_timestamp, including "deactivated" versions, with no flag
    anywhere calling out "this product was inactive when this order
    happened." Nothing breaks, but nothing tells you either.

This is intentional — it's a documented known limitation ("no explicit
handling of soft-deletes coming through CDC"). Treat this exercise as
"go find the gap," not "watch a feature work."

updated_timestamp is NOT set here — raw.products has a BEFORE UPDATE trigger
(raw.set_updated_timestamp) that always overwrites it with clock_timestamp(),
so it lands at whatever real moment you run this script.
"""

from _db import get_connection

PRODUCT_ID = 3


def main():
    conn = get_connection()
    with conn.cursor() as cur:
        cur.execute(
            "SELECT product_name, is_active, updated_timestamp FROM raw.products "
            "WHERE product_id = %s",
            (PRODUCT_ID,),
        )
        before = cur.fetchone()
        if before is None:
            raise SystemExit(f"product_id={PRODUCT_ID} not found in raw.products")
        print(f"Before: product_name={before[0]!r}, is_active={before[1]!r}, "
              f"updated_timestamp={before[2]}")

        cur.execute(
            """
            UPDATE raw.products
            SET is_active = 'N'
            WHERE product_id = %s
            RETURNING updated_timestamp
            """,
            (PRODUCT_ID,),
        )
        (new_timestamp,) = cur.fetchone()
    conn.commit()
    conn.close()

    print(f"After:  is_active='N', updated_timestamp={new_timestamp} (set by trigger)")
    print("\nDone. Re-run the pipeline, then run the Exercise 3 queries and see for "
          "yourself that nothing downstream reacts to this.")


if __name__ == "__main__":
    main()
