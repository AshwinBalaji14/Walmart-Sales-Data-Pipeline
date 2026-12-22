-- checkingBronze
{# SELECT customer_id, city, updated_timestamp
FROM walmart.bronze.customers
WHERE customer_id = 522; #}

-- checkingsilver

{# SELECT customer_id, city, updated_timestamp, processed_at
FROM walmart.silver_t.customers_t
WHERE customer_id = 522; #}

-- Sanity check: exactly one row per customer_id (proves dedup is working —
-- or exposes it if it isn't)
SELECT customer_id, COUNT(*) AS row_count
FROM walmart.silver_t.customers_t
GROUP BY customer_id
HAVING COUNT(*) > 1;

-- checking obt
{# SELECT order_id, order_timestamp, customer_city
FROM walmart.silver_b.obt_b
WHERE customer_id = 522
ORDER BY order_timestamp; #}

-- checking gold
{# SELECT
    customer_id,
    dbt_valid_from,
    dbt_valid_to,
    dbt_scd_id
FROM walmart.gold.dim_customers
WHERE customer_id = 522
ORDER BY dbt_valid_from; #}

