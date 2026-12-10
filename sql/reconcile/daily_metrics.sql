-- Daily metrics for reconciliation, one row per day.
-- Runs UNCHANGED on MySQL and on Databricks SQL: only {table} is filled in by
-- scripts/06_reconcile.py. Uses only SQL both engines read the same way (no COUNT_IF,
-- no engine-specific date functions), so any difference comes from the data or the engine,
-- never from two different queries.
SELECT
    DATE(invoice_date)                                        AS day,
    COUNT(*)                                                  AS order_lines,
    SUM(quantity * price)                                     AS revenue,
    SUM(quantity)                                             AS units,
    COUNT(DISTINCT invoice)                                   AS invoices,
    SUM(CASE WHEN invoice LIKE 'C%' THEN 1 ELSE 0 END)        AS cancellation_lines,
    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END)      AS lines_without_customer,
    COUNT(DISTINCT stock_code)                                AS stock_codes
FROM {table}
GROUP BY DATE(invoice_date)
ORDER BY day
