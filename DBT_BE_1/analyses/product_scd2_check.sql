-- SELECT product_id, product_name, is_active, updated_timestamp
-- FROM walmart.bronze.products
-- WHERE product_id = 3;


-- SELECT product_id, product_name, is_active, updated_timestamp
-- FROM walmart.silver_t.products_t
-- WHERE product_id = 3;


SELECT product_id, product_name, product_is_active, dbt_valid_from, dbt_valid_to
FROM walmart.gold.dim_products
WHERE product_id = 3
ORDER BY dbt_valid_from;