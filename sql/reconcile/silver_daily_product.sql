-- Hop 3, silver side: daily product revenue rebuilt straight from silver order lines,
-- with the same definitions as gold_daily_revenue (line_type = 'product'; sales and
-- cancellations kept apart). Compared to gold_daily_product.sql day by day.
SELECT
    invoice_day                                                              AS day,
    SUM(revenue)                                                             AS net_revenue,
    COALESCE(SUM(CASE WHEN NOT is_cancellation THEN revenue END), 0)         AS gross_sales,
    COALESCE(SUM(CASE WHEN is_cancellation THEN revenue END), 0)             AS cancellations,
    COALESCE(SUM(CASE WHEN NOT is_cancellation THEN quantity END), 0)        AS units_sold,
    SUM(CASE WHEN NOT is_cancellation THEN 1 ELSE 0 END)                     AS product_lines,
    COUNT(DISTINCT CASE WHEN NOT is_cancellation THEN invoice END)           AS invoices
FROM workspace.online_retail.silver_order_lines
WHERE line_type = 'product'
GROUP BY invoice_day
ORDER BY day
