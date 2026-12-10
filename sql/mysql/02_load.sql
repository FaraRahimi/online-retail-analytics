-- 02_load.sql
-- Load the CSV from scripts/01_xlsx_to_csv.py into raw_order_lines.
-- Run from the repo root, with local file loading allowed in the client:
--   mysql -u root --local-infile=1 < sql/mysql/02_load.sql
-- The server must allow it too (once per MySQL install):
--   mysql -u root -e "SET PERSIST local_infile = 1;"

USE online_retail;

-- Empty the table first, so this file can be run again on its own;
-- TRUNCATE also restarts line_id at 1, so line_id always means "row N of the CSV"
TRUNCATE TABLE raw_order_lines;

-- Load the CSV:
-- * OPTIONALLY ENCLOSED BY '"': text with commas is quoted, and "" inside a quoted
--   value means one double quote (RECORD FRAME 7"" SINGLE SIZE)
-- * ESCAPED BY '': the backslash is ordinary text here (BEADED CRYSTAL HEART PINK\ON STICK);
--   with the default, MySQL would read \O as an escape and change the description
-- * IGNORE 1 LINES: skip the header row
-- * description and customer_id go through a variable first, so an empty field
--   becomes NULL; loaded straight in, an empty customer_id would become 0
LOAD DATA LOCAL INFILE 'data/raw/online_retail_ii.csv'
INTO TABLE raw_order_lines
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY ''
LINES TERMINATED BY '\n'
IGNORE 1 LINES
(invoice, stock_code, @description, quantity, invoice_date, price, @customer_id, country)
SET description = NULLIF(@description, ''),
    customer_id = NULLIF(@customer_id, '');

-- With LOCAL, MySQL turns bad values into warnings instead of stopping, so a
-- problem would load silently. This must show 0.
SHOW COUNT(*) WARNINGS;
