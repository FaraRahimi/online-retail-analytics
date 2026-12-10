# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Silver: order lines cleaned with written rules
# MAGIC
# MAGIC **Input:** `workspace.online_retail.bronze_order_lines` (from `01_bronze`).
# MAGIC
# MAGIC **Output:**
# MAGIC - `workspace.online_retail.silver_order_lines`: the rows kept, cleaned and labelled.
# MAGIC - `workspace.online_retail.silver_rejected_lines`: the rows removed, each with the rule that removed it.
# MAGIC   Nothing is thrown away, so every rule can be checked or undone.
# MAGIC
# MAGIC **The rules** (decided before this code was written, see the README "Cleaning rules"):
# MAGIC
# MAGIC | Rule | What | Action |
# MAGIC |---|---|---|
# MAGIC | S1 | Exact duplicate rows (all 8 source columns equal) | keep the first copy, remove the extra copies |
# MAGIC | S2 | Price 0 (stock corrections, all missing descriptions) | remove |
# MAGIC | S3 | Test products `TEST001`, `TEST002` | remove |
# MAGIC | S4 | Giant orders (10,000+ units) cancelled the same day | remove the sale and its cancellation |
# MAGIC | S5 | Stock codes in two letter cases (`85123A`, `85123a`) | upper-case and trim |
# MAGIC | S6 | Descriptions with outer or repeated spaces | trim, collapse spaces |
# MAGIC | S7 | Postage, fees, adjustments, discounts, samples, vouchers | label with `line_type` |
# MAGIC | S8 | Cancellations (invoice starts with `C`) | keep, flag `is_cancellation` |
# MAGIC | S9 | Missing customer ID | keep, flag `has_customer` |
# MAGIC | S10 | Revenue | `quantity * price`, exact decimal |
# MAGIC
# MAGIC A row is removed by the **first** rule it matches (S1, then S2, S3, S4).

# COMMAND ----------

# Settings: table names and the numbers we already know from MySQL
CATALOG = "workspace"
SCHEMA = "online_retail"
BRONZE = f"{CATALOG}.{SCHEMA}.bronze_order_lines"
SILVER = f"{CATALOG}.{SCHEMA}.silver_order_lines"
REJECTED = f"{CATALOG}.{SCHEMA}.silver_rejected_lines"

# The eight columns that came from the shop; two rows are duplicates when all eight are equal
SOURCE_COLS = ["invoice", "stock_code", "description", "quantity", "invoice_date", "price", "customer_id", "country"]

# Known from MySQL (sql/mysql/03_checks.sql, check 15): extra copies of exact duplicates
EXPECTED_DUPLICATE_COPIES = 11_812

# S7: which stock codes are not product sales (compared after upper-casing, rule S5)
LINE_TYPES = {
    "postage": ["POST", "DOT", "C2"],
    "fee": ["BANK CHARGES", "AMAZONFEE", "CRUK"],
    "adjustment": ["M", "ADJUST", "ADJUST2", "B"],
    "discount": ["D"],
    "sample": ["S"],
    "voucher": ["GIFT", "C3"],  # plus every code starting with GIFT_ (gift vouchers), below
}
TEST_CODES = ["TEST001", "TEST002"]

# COMMAND ----------

# Read bronze and number the copies of each exact duplicate (S1): copy 1 is the lowest line_id
from pyspark.sql import Window
from pyspark.sql import functions as F

bronze = spark.table(BRONZE)
bronze_rows = bronze.count()

copies = Window.partitionBy(*SOURCE_COLS).orderBy("line_id")
lines = bronze.withColumn("_copy_no", F.row_number().over(copies))

# COMMAND ----------

# S4: find giant sales (10,000+ units) cancelled by the same customer, same product, quantity
# and price, on the same day, and collect the line_id of both the sale and the cancellation
sales = lines.filter(~F.col("invoice").startswith("C") & (F.col("quantity") >= 10_000)).alias("s")
cancels = lines.filter(F.col("invoice").startswith("C")).alias("c")

pairs = sales.join(
    cancels,
    (F.col("s.stock_code") == F.col("c.stock_code"))
    & (F.col("s.customer_id") == F.col("c.customer_id"))
    & (F.col("s.price") == F.col("c.price"))
    & (F.col("c.quantity") == -F.col("s.quantity"))
    & (F.to_date("s.invoice_date") == F.to_date("c.invoice_date"))
    & (F.col("c.invoice_date") >= F.col("s.invoice_date")),
)
pairs.select("s.invoice", "c.invoice", "s.stock_code", "s.description", "s.quantity", "s.invoice_date", "c.invoice_date").show(truncate=False)

giant_ids = [r[0] for r in pairs.select("s.line_id").collect()] + [r[0] for r in pairs.select("c.line_id").collect()]
assert len(giant_ids) == 4, f"Expected 2 reversed giant orders (4 lines), found {len(giant_ids)} lines"

# COMMAND ----------

# Give every row its reject reason: the first rule it matches (S1, S2, S3, S4), or none if kept
code_upper = F.upper(F.trim(F.col("stock_code")))

lines = lines.withColumn(
    "reject_reason",
    F.when(F.col("_copy_no") > 1, "S1_duplicate_copy")
    .when(F.col("price") == 0, "S2_zero_price")
    .when(code_upper.isin(TEST_CODES), "S3_test_line")
    .when(F.col("line_id").isin(giant_ids), "S4_reversed_giant_order"),
)

# COMMAND ----------

# The removed rows: bronze columns exactly as they were, plus the rule that removed them
rejected = lines.filter(F.col("reject_reason").isNotNull()).drop("_copy_no")

# COMMAND ----------

# The kept rows, cleaned: S5 stock code, S6 description, S7 line type, S8 to S10 flags and revenue
line_type = F.lit("product")
for name, codes in reversed(list(LINE_TYPES.items())):
    line_type = F.when(code_upper.isin(codes), name).otherwise(line_type)
line_type = F.when(code_upper.startswith("GIFT_"), "voucher").otherwise(line_type)

silver = (
    lines.filter(F.col("reject_reason").isNull())
    .select(
        "line_id",
        "invoice",
        F.col("invoice_date"),
        F.to_date("invoice_date").alias("invoice_day"),
        code_upper.alias("stock_code"),                                                   # S5
        F.regexp_replace(F.trim(F.col("description")), " {2,}", " ").alias("description"),  # S6
        "quantity",
        "price",
        (F.col("quantity") * F.col("price")).alias("revenue"),                           # S10
        line_type.alias("line_type"),                                                     # S7
        F.col("invoice").startswith("C").alias("is_cancellation"),                        # S8
        "customer_id",
        F.col("customer_id").isNotNull().alias("has_customer"),                           # S9
        "country",
        "_ingested_at",
        "_source_file",
    )
)

# COMMAND ----------

# Save both tables; overwrite makes the notebook safe to run again
for df, table in [(silver, SILVER), (rejected, REJECTED)]:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

spark.sql(f"""COMMENT ON TABLE {SILVER} IS
  'Silver: order lines after cleaning rules S1 to S10 (see README). One row per order line. Revenue = quantity * price. Net revenue = SUM(revenue) WHERE line_type = ''product'' (cancellations included as negative lines).'""")
spark.sql(f"""COMMENT ON TABLE {REJECTED} IS
  'Rows removed from bronze on the way to silver, unchanged, with reject_reason = the first rule they matched (S1 to S4).'""")

# Column descriptions: they show in the catalog, and Genie (Phase 7) reads them
column_comments = {
    "line_id": "Primary key from the MySQL source table, traces a row back to MySQL and bronze",
    "invoice": "Invoice number; starts with C for a cancellation, A for a bad-debt adjustment",
    "invoice_date": "Date and time of the invoice (UK local time, no time zone)",
    "invoice_day": "Calendar date of the invoice",
    "stock_code": "Product code, upper-cased and trimmed (rule S5)",
    "description": "Product name, trimmed, repeated spaces collapsed (rule S6)",
    "quantity": "Units; negative on cancellations",
    "price": "Unit price in GBP, 3 decimals",
    "revenue": "quantity * price in GBP; negative on cancellations",
    "line_type": "product, postage, fee, adjustment, discount, sample or voucher (rule S7); only product counts as revenue",
    "is_cancellation": "True when the invoice starts with C (rule S8)",
    "customer_id": "Customer number; NULL for about a fifth of lines (guest or unknown)",
    "has_customer": "True when customer_id is known; customer analyses use only these rows (rule S9)",
    "country": "Country of the customer",
}
for col, text in column_comments.items():
    spark.sql(f"ALTER TABLE {SILVER} ALTER COLUMN {col} COMMENT '{text}'")
print(f"Saved {SILVER} and {REJECTED}")

# COMMAND ----------

# Check 1: every bronze row is accounted for, once (bronze = kept + removed, no row in both)
s = spark.table(SILVER)
r = spark.table(REJECTED)
silver_rows, rejected_rows = s.count(), r.count()
in_both = s.select("line_id").intersect(r.select("line_id")).count()
silver_ids = s.select("line_id").distinct().count()

# Check 2: the money is accounted for too (bronze total = kept total + removed total, exact)
total = lambda df: df.select(F.sum(F.col("quantity") * F.col("price"))).first()[0]
bronze_total, silver_total, rejected_total = total(bronze), total(s), total(r)

# Per-rule counts and revenue, for the README and the Phase 3 issue log
per_rule = {
    row.reject_reason: (row.rows, row.revenue)
    for row in r.groupBy("reject_reason").agg(F.count("*").alias("rows"), F.sum(F.col("quantity") * F.col("price")).alias("revenue")).collect()
}
for rule in sorted(per_rule):
    print(f"{rule:26} {per_rule[rule][0]:>8,} rows   £{per_rule[rule][1]:>12,}")
print(f"{'kept in silver':26} {silver_rows:>8,} rows   £{silver_total:>12,}")
print(f"{'bronze':26} {bronze_rows:>8,} rows   £{bronze_total:>12,}")

checks = {
    "bronze = silver + rejected": bronze_rows == silver_rows + rejected_rows,
    "no line_id in both tables": in_both == 0,
    "line_id unique in silver": silver_ids == silver_rows,
    "bronze total = silver + rejected total": bronze_total == silver_total + rejected_total,
    "S1 copies = MySQL's 11,812": per_rule["S1_duplicate_copy"][0] == EXPECTED_DUPLICATE_COPIES,
    "S4 = 4 lines, net £0": per_rule["S4_reversed_giant_order"] == (4, 0),
    "no zero price left": s.filter(F.col("price") == 0).count() == 0,
    "no missing description left": s.filter(F.col("description").isNull()).count() == 0,
    "negative prices only on adjustments": s.filter((F.col("price") < 0) & (F.col("line_type") != "adjustment")).count() == 0,
    "no lower-case stock code left": s.filter(F.col("stock_code") != F.upper("stock_code")).count() == 0,
}
for name, ok in checks.items():
    print(f"{'PASS' if ok else 'FAIL'}  {name}")
assert all(checks.values()), "Silver checks failed: " + ", ".join(n for n, ok in checks.items() if not ok)

# COMMAND ----------

# What silver looks like now: revenue by line type, and the stock code count after S5
by_type = s.groupBy("line_type").agg(
    F.count("*").alias("lines"),
    F.sum("revenue").alias("revenue"),
).orderBy(F.desc("lines"))
by_type.show()
stock_codes = s.select("stock_code").distinct().count()
net_revenue = s.filter(F.col("line_type") == "product").select(F.sum("revenue")).first()[0]
print(f"Distinct stock codes after S5: {stock_codes:,}")
print(f"Net product revenue (sales minus cancellations): £{net_revenue:,}")

# COMMAND ----------

# Hand a short summary back to the runner script
import json

dbutils.notebook.exit(json.dumps({
    "silver_rows": silver_rows,
    "rejected_rows": rejected_rows,
    "per_rule": {k: [v[0], str(v[1])] for k, v in sorted(per_rule.items())},
    "net_product_revenue": str(net_revenue),
    "stock_codes": stock_codes,
    "line_types": {row.line_type: [row.lines, str(row.revenue)] for row in by_type.collect()},
    "checks": "all PASS",
}))
