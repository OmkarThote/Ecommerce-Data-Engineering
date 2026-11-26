-- =============================================================================
-- Business Reports SQL (ANSI-SQL compatible with Snowflake & SQLite)
-- =============================================================================

-- REPORT 1: Executive KPI Summary
SELECT
    COUNT(*) AS total_orders,
    SUM(CASE WHEN order_status IN ('COMPLETED', 'SHIPPED') THEN 1 ELSE 0 END) AS fulfilled_orders,
    COUNT(DISTINCT customer_id) AS active_customers,
    SUM(quantity) AS total_units,
    ROUND(SUM(gross_amount), 2) AS gross_revenue,
    ROUND(SUM(discount_amount), 2) AS total_discounts,
    ROUND(SUM(net_revenue), 2) AS total_net_revenue,
    ROUND(SUM(profit_amount), 2) AS total_profit,
    ROUND(
        AVG(CASE WHEN order_status IN ('COMPLETED', 'SHIPPED') THEN net_revenue END),
        2
    ) AS avg_fulfilled_order_value
FROM FACT_ORDERS;

-- REPORT 2: Top 10 Customers by Total Revenue
SELECT
    customer_id,
    customer_name,
    country,
    customer_segment,
    total_order_count,
    fulfilled_order_count,
    total_units_purchased,
    ROUND(total_revenue, 2) AS total_revenue,
    ROUND(total_profit, 2) AS total_profit,
    ROUND(avg_order_value, 2) AS avg_order_value,
    last_order_date
FROM AGG_CUSTOMER_REVENUE
ORDER BY total_revenue DESC, fulfilled_order_count DESC
LIMIT 10;

-- REPORT 3: Revenue & Order Count by Product Category
SELECT
    category,
    COUNT(*) AS total_orders,
    SUM(CASE WHEN order_status IN ('COMPLETED', 'SHIPPED') THEN 1 ELSE 0 END) AS fulfilled_orders,
    SUM(quantity) AS units_sold,
    ROUND(SUM(net_revenue), 2) AS total_revenue,
    ROUND(SUM(profit_amount), 2) AS total_profit,
    ROUND(
        100.0 * SUM(net_revenue) / NULLIF((SELECT SUM(net_revenue) FROM FACT_ORDERS), 0),
        2
    ) AS revenue_share_pct
FROM FACT_ORDERS
GROUP BY category
ORDER BY total_revenue DESC;

-- REPORT 4: Monthly Revenue & Order Count Trend
SELECT
    SUBSTR(CAST(order_date AS VARCHAR), 1, 7) AS order_month,
    COUNT(*) AS total_orders,
    SUM(CASE WHEN order_status IN ('COMPLETED', 'SHIPPED') THEN 1 ELSE 0 END) AS fulfilled_orders,
    COUNT(DISTINCT customer_id) AS unique_customers,
    ROUND(SUM(net_revenue), 2) AS total_revenue,
    ROUND(SUM(profit_amount), 2) AS total_profit
FROM FACT_ORDERS
GROUP BY SUBSTR(CAST(order_date AS VARCHAR), 1, 7)
ORDER BY order_month ASC;

-- REPORT 5: Country & Segment Performance
SELECT
    country,
    customer_segment,
    COUNT(DISTINCT customer_id) AS customer_count,
    COUNT(*) AS total_orders,
    ROUND(SUM(net_revenue), 2) AS total_revenue,
    ROUND(AVG(CASE WHEN order_status IN ('COMPLETED', 'SHIPPED') THEN net_revenue END), 2) AS avg_order_value
FROM FACT_ORDERS
GROUP BY country, customer_segment
ORDER BY total_revenue DESC;

-- REPORT 6: Order Status & Payment Method Breakdown
SELECT
    order_status,
    payment_method,
    COUNT(*) AS order_count,
    ROUND(SUM(gross_amount), 2) AS gross_amount,
    ROUND(SUM(net_revenue), 2) AS net_revenue
FROM FACT_ORDERS
GROUP BY order_status, payment_method
ORDER BY order_status ASC, order_count DESC;
