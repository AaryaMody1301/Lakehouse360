CREATE TEMPORARY VIEW customer_history AS
SELECT customer_id, region, valid_from,
       LEAD(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from) AS valid_to
FROM bronze_customers;

CREATE TEMPORARY VIEW current_orders AS
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY revision DESC) AS rn
  FROM bronze_orders
)
SELECT order_id, customer_id, ordered_on, amount_cents
FROM ranked WHERE rn = 1 AND operation = 'UPSERT';

CREATE TEMPORARY VIEW silver_orders AS
SELECT o.*, c.region FROM current_orders o
JOIN customer_history c ON c.customer_id = o.customer_id
 AND o.ordered_on >= c.valid_from
 AND (o.ordered_on < c.valid_to OR c.valid_to IS NULL);

CREATE TEMPORARY VIEW gold_sales AS
SELECT ordered_on, region, COUNT(*) AS orders, SUM(amount_cents) AS revenue_cents
FROM silver_orders GROUP BY ordered_on, region;

CREATE TEMPORARY VIEW discrepancies AS
SELECT 'missing_or_changed' AS reason, e.order_id
FROM source_snapshot e LEFT JOIN silver_orders s
  ON s.order_id=e.order_id AND s.amount_cents=e.amount_cents
 AND s.region=e.region AND s.ordered_on=e.ordered_on
WHERE s.order_id IS NULL
UNION ALL
SELECT 'unexpected', s.order_id FROM silver_orders s
LEFT JOIN source_snapshot e ON s.order_id=e.order_id WHERE e.order_id IS NULL
UNION ALL
SELECT 'unmapped_customer', o.order_id FROM current_orders o
LEFT JOIN silver_orders s ON s.order_id=o.order_id WHERE s.order_id IS NULL;
