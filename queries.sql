-- Run these in Athena with database olist_db selected.
-- Table created by the Glue crawler: order_items_enriched

-- 1. Monthly revenue with month-over-month growth (CTE + LAG window function)
WITH monthly AS (
    SELECT purchase_year AS yr,
           purchase_month AS mon,
           ROUND(SUM(price), 2) AS revenue,
           COUNT(DISTINCT order_id) AS orders
    FROM olist_db.order_items_enriched
    WHERE order_status <> 'canceled'
    GROUP BY purchase_year, purchase_month
)
SELECT yr,
       mon,
       revenue,
       orders,
       ROUND(100.0 * (revenue - LAG(revenue) OVER (ORDER BY yr, mon))
             / LAG(revenue) OVER (ORDER BY yr, mon), 1) AS mom_growth_pct
FROM monthly
ORDER BY yr, mon;


-- 2. Top 5 product categories by revenue in each year (CTE + RANK window function)
WITH cat AS (
    SELECT purchase_year AS yr,
           product_category,
           ROUND(SUM(price), 2) AS revenue
    FROM olist_db.order_items_enriched
    WHERE order_status <> 'canceled'
    GROUP BY purchase_year, product_category
),
ranked AS (
    SELECT yr,
           product_category,
           revenue,
           RANK() OVER (PARTITION BY yr ORDER BY revenue DESC) AS rnk
    FROM cat
)
SELECT yr, product_category, revenue, rnk
FROM ranked
WHERE rnk <= 5
ORDER BY yr, rnk;


-- 3. Delivery delay by customer state (one row per order, states with 50+ delivered orders)
WITH per_order AS (
    SELECT order_id,
           customer_state,
           MAX(delivery_delay_days) AS delay_days
    FROM olist_db.order_items_enriched
    WHERE delivery_delay_days IS NOT NULL
    GROUP BY order_id, customer_state
)
SELECT customer_state,
       COUNT(*) AS delivered_orders,
       ROUND(AVG(delay_days), 1) AS avg_delay_days,
       ROUND(100.0 * AVG(CASE WHEN delay_days > 0 THEN 1.0 ELSE 0.0 END), 1) AS pct_late
FROM per_order
GROUP BY customer_state
HAVING COUNT(*) >= 50
ORDER BY avg_delay_days DESC;


-- 4. Repeat vs one-time customers
WITH cust AS (
    SELECT customer_unique_id,
           COUNT(DISTINCT order_id) AS orders
    FROM olist_db.order_items_enriched
    GROUP BY customer_unique_id
)
SELECT CASE WHEN orders = 1 THEN 'one-time' ELSE 'repeat' END AS customer_type,
       COUNT(*) AS customers,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct_of_customers
FROM cust
GROUP BY CASE WHEN orders = 1 THEN 'one-time' ELSE 'repeat' END;
