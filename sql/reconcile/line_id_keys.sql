-- Key check (decision R4): is every line_id there exactly once?
-- Runs unchanged on MySQL and Databricks; {table} is a table or a subquery.
-- Expected for the full data: 1,044,848 rows and distinct ids, 1 to 1,044,848,
-- summing to 545,854,193,976 (n * (n + 1) / 2).
SELECT
    COUNT(*)                  AS id_rows,
    COUNT(DISTINCT line_id)   AS distinct_ids,
    MIN(line_id)              AS min_id,
    MAX(line_id)              AS max_id,
    SUM(line_id)              AS sum_ids
FROM {table}
