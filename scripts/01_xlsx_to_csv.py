"""Convert the UCI Online Retail II Excel file into one CSV for the MySQL source database.

Run from the repo root:  python scripts/01_xlsx_to_csv.py

What it does:
1. Reads both yearly sheets, with Invoice and StockCode as text.
2. Removes the overlap between the sheets (decision P1): sheet 2 is used only from
   2010-12-10, because 1 to 9 December 2010 is already in sheet 1.
3. Writes one UTF-8 CSV, quoting text only where needed (descriptions contain commas).
4. Checks the row count against the number written in the README before running, and
   prints the checksums that sql/mysql/03_checks.sql must match.

Nothing else is cleaned here. Duplicates, cancellations, missing customer IDs and the
other data problems are real source problems, so they stay in the source database.
"""

import csv
from pathlib import Path

import pandas as pd

# Paths, relative to the repo root
SOURCE = Path("data/raw/online_retail_II.xlsx")
TARGET = Path("data/raw/online_retail_ii.csv")

# The numbers written in the README before this script was ever run
EXPECTED_ROWS = 1_044_848
SHEET_2_STARTS = "2010-12-10"

# Read both sheets; Invoice and StockCode must stay text ("C489449", "85123A")
sheets = pd.read_excel(
    SOURCE,
    sheet_name=None,
    dtype={"Invoice": str, "StockCode": str, "Description": str, "Country": str},
)
sheet_1, sheet_2 = sheets["Year 2009-2010"], sheets["Year 2010-2011"]
print(f"Sheet 1: {len(sheet_1):,} rows, sheet 2: {len(sheet_2):,} rows")

# Decision P1: drop sheet 2's copy of the overlap week, then stack the sheets
sheet_2_kept = sheet_2[sheet_2["InvoiceDate"] >= SHEET_2_STARTS]
print(f"Overlap rows removed from sheet 2: {len(sheet_2) - len(sheet_2_kept):,}")
orders = pd.concat([sheet_1, sheet_2_kept], ignore_index=True)

# Customer ID: a whole number that can be empty (Excel gives 13085.0)
orders["Customer ID"] = orders["Customer ID"].astype("Int64")

# Plain column names that work in MySQL and Databricks without quoting
orders.columns = [
    "invoice", "stock_code", "description", "quantity",
    "invoice_date", "price", "customer_id", "country",
]

# Write one CSV: UTF-8 for the £ sign, quotes only where a value needs them,
# an empty field for a missing value, dates as YYYY-MM-DD HH:MM:SS
orders.to_csv(
    TARGET,
    index=False,
    encoding="utf-8",
    quoting=csv.QUOTE_MINIMAL,
    date_format="%Y-%m-%d %H:%M:%S",
)
print(f"Written: {TARGET} ({len(orders):,} rows)")

# Check 1: the row count must match the number written before running
assert len(orders) == EXPECTED_ROWS, f"expected {EXPECTED_ROWS:,} rows, got {len(orders):,}"
print(f"Row count matches the expected {EXPECTED_ROWS:,}")

# Checksum: total quantity x price, calculated exactly.
# Prices have up to 3 decimals, so price x 1000 is a whole number; whole-number sums
# have no rounding error, unlike adding up a million decimal numbers.
price_thousandths = (orders["price"] * 1000).round().astype("int64")
total = (price_thousandths * orders["quantity"]).sum() / 1000
print(f"Python checksum, total quantity x price: {total:,.3f}")

# Facts for the MySQL checks in sql/mysql/03_checks.sql
print(f"Rows without a customer ID: {orders['customer_id'].isna().sum():,}")
print(f"First invoice date: {orders['invoice_date'].min()}")
print(f"Last invoice date:  {orders['invoice_date'].max()}")
