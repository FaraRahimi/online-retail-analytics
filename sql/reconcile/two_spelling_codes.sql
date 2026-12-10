-- Issue I-1 test (Databricks, bronze): per day, how many extra spellings of a stock code
-- that differ only in letter case were sold (85123A and 85123a on the same day = 1).
-- MySQL's collation counts those as one code, so on each day this must equal
-- bronze stock_codes minus MySQL stock_codes.
SELECT day, SUM(spellings - 1) AS extra_spellings
FROM (
    SELECT DATE(invoice_date) AS day, UPPER(stock_code) AS code, COUNT(DISTINCT stock_code) AS spellings
    FROM workspace.online_retail.bronze_order_lines
    GROUP BY DATE(invoice_date), UPPER(stock_code)
) AS codes
GROUP BY day
HAVING SUM(spellings - 1) > 0
ORDER BY day
