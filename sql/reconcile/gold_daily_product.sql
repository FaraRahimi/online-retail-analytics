-- Hop 3, gold side: the same six metrics as stored in gold_daily_revenue (739 calendar days).
SELECT date AS day, net_revenue, gross_sales, cancellations, units_sold, product_lines, invoices
FROM workspace.online_retail.gold_daily_revenue
ORDER BY day
