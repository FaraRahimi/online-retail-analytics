# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Bronze: raw order lines as a Delta table
# MAGIC
# MAGIC **Input:** the newest Parquet extract in the volume `/Volumes/workspace/online_retail/landing/`
# MAGIC (written by `scripts/02_extract_from_mysql.py`, uploaded by `scripts/03_upload_to_databricks.py`).
# MAGIC
# MAGIC **Output:** the Delta table `workspace.online_retail.bronze_order_lines`.
# MAGIC
# MAGIC Bronze means "as received": no row is removed and no value is changed. Two columns are added
# MAGIC so every row can be traced back: `_ingested_at` (when it was loaded) and `_source_file`
# MAGIC (which file it came from). Cleaning happens in `02_silver`.
# MAGIC
# MAGIC The last cell checks the table against the MySQL source and stops the run if anything differs.

# COMMAND ----------

# Settings: where the file lands, where the table goes, and what MySQL says the numbers must be
from decimal import Decimal

CATALOG = "workspace"
SCHEMA = "online_retail"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"
TABLE = f"{CATALOG}.{SCHEMA}.bronze_order_lines"

# Expected values, measured in MySQL (sql/mysql/03_checks.sql)
EXPECTED_ROWS = 1_044_848
EXPECTED_TOTAL = Decimal("18909762.118")  # SUM(quantity * price), exact
EXPECTED_NULL_CUSTOMERS = 235_287

# COMMAND ----------

# Pick the newest extract: file names carry the extract date, so the last name sorted is the newest
files = sorted(f.path for f in dbutils.fs.ls(LANDING) if f.name.startswith("raw_order_lines_") and f.name.endswith(".parquet"))
assert files, f"No extract found in {LANDING}"
source_file = files[-1]
print(f"{len(files)} extract(s) in the volume, using: {source_file}")

# COMMAND ----------

# Read the file and add the two lineage columns; nothing else changes
from pyspark.sql import functions as F

bronze = (
    spark.read.parquet(source_file)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)
bronze.printSchema()

# COMMAND ----------

# Save as a Delta table; overwrite makes the notebook safe to run again (same input, same table)
(
    bronze.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TABLE)
)

# Describe the table, so anyone browsing the catalog knows what it holds
spark.sql(f"""
    COMMENT ON TABLE {TABLE} IS
    'Bronze: UCI Online Retail II order lines as received from the MySQL source (sheet overlap already removed, nothing else changed). One row per order line. _ingested_at and _source_file trace each row to its load.'
""")
print(f"Saved {TABLE}")

# COMMAND ----------

# Check the saved table against MySQL: rows, exact money total, missing customers
check = spark.sql(f"""
    SELECT
        COUNT(*)                                    AS rows,
        SUM(quantity * price)                       AS total,
        COUNT_IF(customer_id IS NULL)               AS null_customers,
        COUNT(DISTINCT stock_code)                  AS stock_codes,
        MIN(invoice_date)                           AS first_date,
        MAX(invoice_date)                           AS last_date,
        COUNT(DISTINCT _source_file)                AS source_files
    FROM {TABLE}
""").first()

results = {
    "rows": (check.rows, EXPECTED_ROWS),
    "total": (check.total, EXPECTED_TOTAL),
    "null_customers": (check.null_customers, EXPECTED_NULL_CUSTOMERS),
    "source_files": (check.source_files, 1),
}
for name, (actual, expected) in results.items():
    print(f"{name:15} actual {actual!s:>15}   expected {expected!s:>15}   {'PASS' if actual == expected else 'FAIL'}")
print(f"stock codes (case-sensitive): {check.stock_codes}  (MySQL counts 5,132 because it ignores case)")
print(f"dates: {check.first_date} to {check.last_date}")

failed = [name for name, (actual, expected) in results.items() if actual != expected]
assert not failed, f"Bronze does not match the source: {failed}"

# COMMAND ----------

# Hand a short summary back to whoever ran the notebook (the runner script prints it)
import json

dbutils.notebook.exit(json.dumps({
    "table": TABLE,
    "source_file": source_file,
    "rows": check.rows,
    "total": str(check.total),
    "null_customers": check.null_customers,
    "stock_codes": check.stock_codes,
    "first_date": str(check.first_date),
    "last_date": str(check.last_date),
    "checks": "all PASS",
}))
