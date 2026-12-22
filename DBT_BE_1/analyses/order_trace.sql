{# SELECT order_id, customer_id, store_id, order_timestamp, order_status, total_amount
FROM walmart.bronze.orders
WHERE order_id = 10001; #}

{# SELECT order_item_id, order_id, product_id, quantity, unit_price, line_amount
FROM walmart.bronze.order_items
WHERE order_id = 10001; #}

{# SELECT order_id, customer_id, store_id, order_timestamp, order_status, total_amount, processed_at
FROM walmart.silver_t.orders_t
WHERE order_id = 10001; #}

{# SELECT order_item_id, order_id, product_id, quantity, unit_price, line_amount, processed_at
FROM walmart.silver_t.order_items_t
WHERE order_id = 10001; #}

{# SELECT
    order_id, order_item_id, quantity, unit_price, line_amount,
    is_line_amount_reconciled, is_return, is_completed, is_cancelled
FROM walmart.gold.fact_orders
WHERE order_id = 10001; #}