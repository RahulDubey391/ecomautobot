MODEL (
  name lakehouse.fct_customer_ltv,
  kind FULL,
  columns (
    customer_id INT,
    total_orders BIGINT,
    completed_orders BIGINT,
    lifetime_spend DOUBLE,
    avg_order_value DOUBLE,
    first_order_date TIMESTAMP,
    last_order_date TIMESTAMP
  ),
  audits (
    not_null(columns := [customer_id, lifetime_spend])
  )
);

SELECT
  customer_id,
  COUNT(order_id) AS total_orders,
  COUNT(CASE WHEN status = 'COMPLETED' THEN order_id END) AS completed_orders,
  ROUND(SUM(CASE WHEN status = 'COMPLETED' THEN amount ELSE 0 END), 2) AS lifetime_spend,
  ROUND(AVG(CASE WHEN status = 'COMPLETED' THEN amount ELSE NULL END), 2) AS avg_order_value,
  MIN(order_timestamp) AS first_order_date,
  MAX(order_timestamp) AS last_order_date
FROM lakehouse.stg_ecommerce_orders
GROUP BY
  customer_id
