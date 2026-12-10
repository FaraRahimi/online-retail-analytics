"""Extract raw_order_lines from the MySQL source database into one Parquet file.

Run from the repo root:  python scripts/02_extract_from_mysql.py

This is the hand-over from the source system to the lakehouse (decision Q1: Parquet).
Parquet stores each column's type with the data, so the exact 3-decimal price, the dates
and the NULLs arrive in Databricks as they are in MySQL, with none of the CSV quoting or
backslash problems from Phase 1.

Checks, all of which must pass:
1. The rows and the checksum in the file equal what MySQL itself reports.
2. Both equal the Phase 1 numbers (1,044,848 rows, 18,909,762.118 GBP).
3. The file, read back from disk, gives the same numbers again.

The MySQL connection defaults to the local root user without a password (the Homebrew
default). To use another login, set MYSQL_URL; never write a password into this file.
"""

import os
from datetime import date
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import create_engine, text

# Where to read from and where to write to
MYSQL_URL = os.environ.get("MYSQL_URL", "mysql+pymysql://root@localhost/online_retail")
EXPORT_DIR = Path("data/export")
TARGET = EXPORT_DIR / f"raw_order_lines_{date.today().isoformat()}.parquet"

# The Phase 1 numbers this extract must reproduce
EXPECTED_ROWS = 1_044_848
EXPECTED_TOTAL = Decimal("18909762.118")

# The file's column types, written out so nothing is guessed:
# whole numbers as int64 (Spark has no unsigned type), price as an exact decimal with
# 3 places, the date without a time zone (the source has none: UK shop time)
SCHEMA = pa.schema([
    ("line_id", pa.int64()),
    ("invoice", pa.string()),
    ("stock_code", pa.string()),
    ("description", pa.string()),
    ("quantity", pa.int64()),
    ("invoice_date", pa.timestamp("us")),
    ("price", pa.decimal128(10, 3)),
    ("customer_id", pa.int64()),
    ("country", pa.string()),
])

engine = create_engine(MYSQL_URL)

# What MySQL itself says, before the extract: rows and exact total quantity x price
with engine.connect() as conn:
    mysql_rows, mysql_total = conn.execute(
        text("SELECT COUNT(*), SUM(quantity * price) FROM raw_order_lines")
    ).one()
print(f"MySQL reports: {mysql_rows:,} rows, total {mysql_total:,.3f}")

# Read every row in line_id order. coerce_float=False keeps price as exact Decimal
# values; pandas' default would quietly turn them into floats, which round
orders = pd.read_sql(
    text("SELECT line_id, invoice, stock_code, description, quantity, invoice_date, "
         "price, customer_id, country FROM raw_order_lines ORDER BY line_id"),
    engine,
    coerce_float=False,
)

# Customer ID: whole number that can be missing (pandas would otherwise make it a float)
orders["customer_id"] = orders["customer_id"].astype("Int64")

# Build the Arrow table with the fixed schema, then write it as Parquet
table = pa.Table.from_pandas(orders, schema=SCHEMA, preserve_index=False)
EXPORT_DIR.mkdir(parents=True, exist_ok=True)
pq.write_table(table, TARGET)
print(f"Written: {TARGET} ({TARGET.stat().st_size / 1_000_000:.1f} MB)")


def rows_and_total(t: pa.Table) -> tuple[int, Decimal]:
    """Row count and exact total quantity x price of an Arrow table."""
    prices = t.column("price").to_pylist()
    quantities = t.column("quantity").to_pylist()
    return t.num_rows, sum((p * q for p, q in zip(prices, quantities)), Decimal(0))


# Check 1 and 2: the table written equals MySQL and the Phase 1 numbers
rows, total = rows_and_total(table)
assert rows == mysql_rows == EXPECTED_ROWS, f"rows: file {rows}, MySQL {mysql_rows}"
assert total == mysql_total == EXPECTED_TOTAL, f"total: file {total}, MySQL {mysql_total}"

# Check 3: read the file back from disk and check again, including NULLs and types
back = pq.read_table(TARGET)
rows_back, total_back = rows_and_total(back)
assert (rows_back, total_back) == (EXPECTED_ROWS, EXPECTED_TOTAL), "file read-back differs"
assert back.schema.equals(SCHEMA), "file schema differs from the planned schema"
nulls = back.column("customer_id").null_count
assert nulls == 235_287, f"customer_id NULLs: {nulls}"

print(f"File checks pass: {rows_back:,} rows, total {total_back:,.3f}, "
      f"{nulls:,} missing customer IDs, schema as planned")
