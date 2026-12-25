MODEL (
  name lakehouse.stg_ecommerce_orders,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column order_timestamp
  ),
  columns (
    order_id INT,
    customer_id INT,
    amount DOUBLE,
    status TEXT,
    order_timestamp TIMESTAMP
  ),
  audits (
    not_null(columns := [order_id, customer_id, amount]),
    unique_values(columns := [order_id])
  )
);

WITH source_orders AS (
  SELECT
    1001 AS order_id, 101 AS customer_id, 149.99 AS amount, 'COMPLETED' AS status, TIMESTAMP '2024-01-10 14:32:00' AS order_timestamp
  UNION ALL
  SELECT
    1002 AS order_id, 102 AS customer_id, 89.50 AS amount, 'COMPLETED' AS status, TIMESTAMP '2024-01-11 09:15:00' AS order_timestamp
  UNION ALL
  SELECT
    1003 AS order_id, 101 AS customer_id, 24.00 AS amount, 'COMPLETED' AS status, TIMESTAMP '2024-01-15 18:45:00' AS order_timestamp
  UNION ALL
  SELECT
    1004 AS order_id, 103 AS customer_id, 410.20 AS amount, 'REFUNDED' AS status, TIMESTAMP '2024-01-18 11:00:00' AS order_timestamp
  UNION ALL
  SELECT
    1005 AS order_id, 102 AS customer_id, 120.00 AS amount, 'COMPLETED' AS status, TIMESTAMP '2024-01-20 16:20:00' AS order_timestamp
)
SELECT
  order_id,
  customer_id,
  ROUND(amount, 2) AS amount,
  UPPER(status) AS status,
  order_timestamp
FROM source_orders
WHERE order_timestamp BETWEEN @start_ds AND @end_ds
