-- 03_checks.sql
-- Validate the load of raw_order_lines. Every expected number was worked out in Python
-- (scripts/01_xlsx_to_csv.py and a read-back of the CSV) before these checks were run, so
-- two separate tools have to agree.
-- Run:  mysql -u root < sql/mysql/03_checks.sql
-- Every row of the result must say PASS.

USE online_retail;

SELECT check_no, check_name, actual, expected,
       IF(actual = expected, 'PASS', 'FAIL') AS result
FROM (

  -- 1. Every CSV row arrived: 525,461 + 541,910 - 22,523 overlap rows
  SELECT 1 AS check_no, 'rows loaded' AS check_name,
         COUNT(*) AS actual, 1044848 AS expected
  FROM raw_order_lines

  -- 2. line_id has no gaps: numbered 1 to N in load order (decision P2)
  UNION ALL
  SELECT 2, 'line_id runs 1 to N with no gaps',
         MAX(line_id) - MIN(line_id) + 1, COUNT(*)
  FROM raw_order_lines

  -- 3. Checksum: total quantity x price equals the Python checksum to the thousandth
  UNION ALL
  SELECT 3, 'total quantity x price (GBP)',
         SUM(quantity * price), 18909762.118
  FROM raw_order_lines

  -- 4. Missing customer IDs arrived as NULL ...
  UNION ALL
  SELECT 4, 'customer_id is NULL',
         SUM(customer_id IS NULL), 235287
  FROM raw_order_lines

  -- 5. ... and never as 0
  UNION ALL
  SELECT 5, 'customer_id is 0',
         SUM(customer_id = 0), 0
  FROM raw_order_lines

  -- 6. Missing descriptions arrived as NULL, not as empty text
  UNION ALL
  SELECT 6, 'description is NULL',
         SUM(description IS NULL), 4275
  FROM raw_order_lines

  UNION ALL
  SELECT 7, 'description is empty text',
         SUM(description = ''), 0
  FROM raw_order_lines

  -- 8. Backslashes kept as text (ESCAPED BY ''), checked by character code 92
  UNION ALL
  SELECT 8, 'descriptions with a backslash',
         SUM(LOCATE(CHAR(92), description) > 0), 12
  FROM raw_order_lines

  -- 9. The pound sign survived (utf8mb4)
  UNION ALL
  SELECT 9, 'descriptions with a pound sign',
         SUM(description LIKE '%£%'), 79
  FROM raw_order_lines

  -- 10. Date range: first and last invoice, as seconds since 1970 so they compare as numbers
  UNION ALL
  SELECT 10, 'first invoice_date (2009-12-01 07:45:00)',
         UNIX_TIMESTAMP(MIN(invoice_date)), UNIX_TIMESTAMP('2009-12-01 07:45:00')
  FROM raw_order_lines

  UNION ALL
  SELECT 11, 'last invoice_date (2011-12-09 12:50:00)',
         UNIX_TIMESTAMP(MAX(invoice_date)), UNIX_TIMESTAMP('2011-12-09 12:50:00')
  FROM raw_order_lines

  -- 12. Known source problems are still in (nothing was cleaned by accident)
  UNION ALL
  SELECT 12, 'cancellation lines (invoice starts with C)',
         SUM(invoice LIKE 'C%'), 19165
  FROM raw_order_lines

  UNION ALL
  SELECT 13, 'bad-debt lines (invoice starts with A)',
         SUM(invoice LIKE 'A%'), 6
  FROM raw_order_lines

  UNION ALL
  SELECT 14, 'exact duplicate rows (copies beyond the first)',
         (SELECT SUM(n - 1) FROM (
            SELECT COUNT(*) AS n FROM raw_order_lines
            GROUP BY BINARY invoice, BINARY stock_code, BINARY description, quantity,
                     invoice_date, price, customer_id, BINARY country) AS line_groups),
         11812

  -- 15. Distinct counts
  UNION ALL
  SELECT 15, 'distinct invoices', COUNT(DISTINCT invoice), 53628 FROM raw_order_lines
  UNION ALL
  SELECT 16, 'distinct customers', COUNT(DISTINCT customer_id), 5942 FROM raw_order_lines
  UNION ALL
  SELECT 17, 'distinct countries', COUNT(DISTINCT country), 43 FROM raw_order_lines

  -- 18 and 19. Stock codes: MySQL compares text ignoring letter case (collation
  -- utf8mb4_0900_ai_ci), so 85123A and 85123a count as one code. Python and Spark are
  -- case-sensitive. Both numbers are checked on purpose: this is a known difference
  -- between the source and the lakehouse, for the Phase 3 issue log.
  UNION ALL
  SELECT 18, 'distinct stock codes, case-sensitive (as Python and Spark count)',
         COUNT(DISTINCT BINARY stock_code), 5305
  FROM raw_order_lines

  UNION ALL
  SELECT 19, 'distinct stock codes, MySQL default (ignores case)',
         COUNT(DISTINCT stock_code), 5132
  FROM raw_order_lines

) AS checks
ORDER BY check_no;
