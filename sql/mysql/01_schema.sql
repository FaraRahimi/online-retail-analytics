-- 01_schema.sql
-- The shop's source database: one raw table holding every order line as received.
-- Run:  mysql -u root < sql/mysql/01_schema.sql
-- Always run 01 then 02: this file drops the table, so the load must follow.
-- Nothing is cleaned here. Duplicates, cancellations and missing IDs are real source
-- problems and stay in, to be handled by written rules in Databricks.

-- The database; utf8mb4 so the pound sign in gift voucher descriptions is stored correctly
CREATE DATABASE IF NOT EXISTS online_retail
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_0900_ai_ci;

USE online_retail;

-- Start clean, so this file can be run again without errors
DROP TABLE IF EXISTS raw_order_lines;

-- One row per product per invoice, the eight source columns plus a row identity
CREATE TABLE raw_order_lines (
  line_id      INT UNSIGNED NOT NULL AUTO_INCREMENT
               COMMENT 'Row identity, numbered by MySQL in load order (decision P2): exact duplicate rows exist, so no source column identifies a row',
  invoice      VARCHAR(10)  NOT NULL
               COMMENT 'Invoice number, source Invoice. Text: C prefix = cancellation, A prefix = bad-debt adjustment. Longest 7',
  stock_code   VARCHAR(20)  NOT NULL
               COMMENT 'Product code, source StockCode. Text: holds letters (85123A) and non-product codes (POST, M, BANK CHARGES). Longest 12',
  description  VARCHAR(100) NULL
               COMMENT 'Product name, source Description. 4,275 empty. Spaces at the start or end kept as received. Longest 35',
  quantity     INT          NOT NULL
               COMMENT 'Units on the line, source Quantity. Negative on cancellations and stock corrections. Range -80,995 to 80,995',
  invoice_date DATETIME     NOT NULL
               COMMENT 'Date and time of the invoice, source InvoiceDate, UK time, always on the minute',
  price        DECIMAL(10,3) NOT NULL
               COMMENT 'Unit price in GBP, source Price. 3 decimals because 0.001 exists (2 would round it to 0.00). Range -53,594.36 to 38,970',
  customer_id  INT UNSIGNED NULL
               COMMENT 'Customer number, source Customer ID. NULL when missing (235,287 rows), never 0. Range 12346 to 18287',
  country      VARCHAR(40)  NOT NULL
               COMMENT 'Customer country, source Country. 43 values. Longest 20',
  PRIMARY KEY (line_id)
) ENGINE = InnoDB
  COMMENT = 'Raw order lines, UCI Online Retail II, sheet overlap removed (decision P1), otherwise as received';
