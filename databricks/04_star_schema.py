# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Star schema: the reporting model
# MAGIC
# MAGIC **Input:** `silver_order_lines` (from `02_silver`) and `gold_daily_revenue` (from `03_gold_daily`).
# MAGIC
# MAGIC **Output:** one fact table and four dimension tables, each joined to the fact by one key.
# MAGIC
# MAGIC | Table | One row per | Key |
# MAGIC |---|---|---|
# MAGIC | `fact_order_lines` | product order line (sales and cancellations) | `line_id` |
# MAGIC | `dim_date` | calendar day, with London weather and England bank holidays | `date` |
# MAGIC | `dim_customer` | customer, plus `-1` "Guest or unknown" | `customer_id` |
# MAGIC | `dim_product` | stock code | `stock_code` |
# MAGIC | `dim_country` | country, with region | `country` |
# MAGIC
# MAGIC **Decisions (README, "Reporting model"):** grain one order line (M1); product lines only (M2);
# MAGIC customer `-1` for lines without a customer, so no join loses revenue (M3); one row per product and
# MAGIC customer with the most frequent value, a tie going to the most recent (M4).
# MAGIC
# MAGIC Primary and foreign keys are declared in Unity Catalog. Databricks does not enforce them, but the
# MAGIC catalog shows the relationships and Genie (Phase 7) uses them to join; the checks at the end prove they hold.

# COMMAND ----------

# Settings: table names and the numbers written in the README before this notebook existed
CATALOG = "workspace"
SCHEMA = "online_retail"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"

SILVER, GOLD_DAILY = T("silver_order_lines"), T("gold_daily_revenue")
FACT, DIM_DATE, DIM_CUSTOMER, DIM_PRODUCT, DIM_COUNTRY = (
    T("fact_order_lines"), T("dim_date"), T("dim_customer"), T("dim_product"), T("dim_country"))

EXPECTED_ROWS = {FACT: 1_021_268, DIM_CUSTOMER: 5_876, DIM_PRODUCT: 4_738, DIM_DATE: 739, DIM_COUNTRY: 43}
from decimal import Decimal
EXPECTED_TOTAL = Decimal("18927399.067")
UNKNOWN_CUSTOMER = -1

# COMMAND ----------

# Start clean: drop the fact first (it holds the foreign keys), then the dimensions.
# Every table is rebuilt from silver and gold, so nothing is lost.
for table in [FACT, DIM_DATE, DIM_CUSTOMER, DIM_PRODUCT, DIM_COUNTRY]:
    spark.sql(f"DROP TABLE IF EXISTS {table}")

# COMMAND ----------

# The fact rows: product lines only (M2), customer -1 when unknown (M3)
from pyspark.sql import Window
from pyspark.sql import functions as F

fact = (
    spark.table(SILVER)
    .filter(F.col("line_type") == "product")
    .select(
        "line_id",
        "invoice",
        "invoice_date",
        F.col("invoice_day").alias("date"),
        F.coalesce(F.col("customer_id"), F.lit(UNKNOWN_CUSTOMER)).alias("customer_id"),
        "stock_code",
        "country",
        "quantity",
        "price",
        "revenue",
        "is_cancellation",
    )
)

# COMMAND ----------

# Helper for M4: for each key, the value used on most lines; a tie goes to the most recent
def most_frequent(df, key, value):
    counted = df.groupBy(key, value).agg(F.count("*").alias("_lines"), F.max("invoice_date").alias("_last_used"))
    best = Window.partitionBy(key).orderBy(F.desc("_lines"), F.desc("_last_used"))
    return (counted.withColumn("_rank", F.row_number().over(best))
            .filter("_rank = 1")
            .select(key, value))

# COMMAND ----------

# dim_product: one row per stock code, the most frequent name, how many names it had, when it sold
silver_products = spark.table(SILVER).filter(F.col("line_type") == "product")
sales = F.col("is_cancellation") == F.lit(False)

dim_product = (
    silver_products.groupBy("stock_code").agg(
        F.countDistinct("description").alias("name_count"),
        F.min(F.when(sales, F.col("invoice_day"))).alias("first_sold_date"),
        F.max(F.when(sales, F.col("invoice_day"))).alias("last_sold_date"),
    )
    .join(most_frequent(silver_products, "stock_code", "description"), "stock_code")
    .select("stock_code", "description", "name_count", "first_sold_date", "last_sold_date")
)

# COMMAND ----------

# dim_customer: one row per known customer (home country = country of most lines), plus -1
known = fact.filter(F.col("customer_id") != UNKNOWN_CUSTOMER)

customers = (
    known.groupBy("customer_id").agg(
        F.countDistinct("country").alias("country_count"),
        F.min(F.when(sales, F.col("date"))).alias("first_order_date"),
        F.max(F.when(sales, F.col("date"))).alias("last_order_date"),
    )
    .join(most_frequent(known, "customer_id", "country").withColumnRenamed("country", "home_country"), "customer_id")
    .select(
        "customer_id",
        F.concat(F.lit("Customer "), F.col("customer_id").cast("string")).alias("customer_label"),
        F.lit(False).alias("is_unknown"),
        "home_country",
        "country_count",
        "first_order_date",
        "last_order_date",
    )
)
unknown = spark.range(1).select(
    F.lit(UNKNOWN_CUSTOMER).cast("bigint").alias("customer_id"),
    F.lit("Guest or unknown").alias("customer_label"),
    F.lit(True).alias("is_unknown"),
    F.lit(None).cast("string").alias("home_country"),
    F.lit(None).cast("bigint").alias("country_count"),
    F.lit(None).cast("date").alias("first_order_date"),
    F.lit(None).cast("date").alias("last_order_date"),
)
dim_customer = customers.unionByName(unknown)

# COMMAND ----------

# dim_country: every country in the fact, with a clean display name and a region.
# The region list is explicit (EU membership as it was in 2009 to 2011), and a check below
# stops the run if a country is missing from it, so nothing falls into a default by accident.
REGIONS = {
    "United Kingdom": ["United Kingdom"],
    "EU": ["Austria", "Belgium", "Cyprus", "Czech Republic", "Denmark", "EIRE", "European Community",
           "Finland", "France", "Germany", "Greece", "Italy", "Lithuania", "Malta", "Netherlands",
           "Poland", "Portugal", "Spain", "Sweden"],
    "Europe outside the EU": ["Channel Islands", "Iceland", "Norway", "Switzerland"],
    "Rest of world": ["Australia", "Bahrain", "Bermuda", "Brazil", "Canada", "Hong Kong", "Israel", "Japan",
                      "Korea", "Lebanon", "Nigeria", "RSA", "Saudi Arabia", "Singapore", "Thailand", "USA",
                      "United Arab Emirates", "West Indies"],
    "Unknown": ["Unspecified"],
}
DISPLAY_NAMES = {"EIRE": "Ireland", "RSA": "South Africa", "USA": "United States", "Korea": "South Korea"}

region_rows = [(c, DISPLAY_NAMES.get(c, c), region, region == "United Kingdom")
               for region, countries in REGIONS.items() for c in countries]
regions = spark.createDataFrame(region_rows, "country string, country_name string, region string, is_uk boolean")

fact_countries = {r.country for r in fact.select("country").distinct().collect()}
missing = fact_countries - {r[0] for r in region_rows}
assert not missing, f"Countries without a region: {missing}"
dim_country = regions.filter(F.col("country").isin(list(fact_countries)))

# COMMAND ----------

# dim_date: the day attributes of gold_daily_revenue (no revenue: that lives in the fact),
# plus labels for reports and the four quarter-end snapshot days of decision D2
SNAPSHOTS = ["2010-12-31", "2011-03-31", "2011-06-30", "2011-09-30"]

dim_date = spark.table(GOLD_DAILY).select(
    "date",
    "year",
    "quarter",
    F.concat(F.lit("Q"), F.col("quarter").cast("string"), F.lit(" "), F.col("year").cast("string")).alias("year_quarter"),
    "month",
    F.date_format("date", "MMMM").alias("month_name"),
    F.date_format("date", "yyyy-MM").alias("year_month"),
    "day_of_week",
    "weekday",
    (F.col("day_of_week") >= 6).alias("is_weekend"),
    "is_trading_day",
    "is_partial_quarter",
    F.col("date").isin([F.lit(d).cast("date") for d in SNAPSHOTS]).alias("is_snapshot_date"),
    "temp_max_c",
    "temp_mean_c",
    "precipitation_mm",
    "rain_mm",
    "sunshine_hours",
    "is_wet_day",
    "is_bank_holiday",
    "holiday_name",
)

# COMMAND ----------

# Save the four dimensions and the fact
for df, table in [(dim_date, DIM_DATE), (dim_customer, DIM_CUSTOMER), (dim_product, DIM_PRODUCT),
                  (dim_country, DIM_COUNTRY), (fact, FACT)]:
    df.write.format("delta").mode("overwrite").saveAsTable(table)
print("Saved fact_order_lines, dim_date, dim_customer, dim_product, dim_country")

# COMMAND ----------

# Descriptions on every table and column: they show in the catalog, and Genie reads them
TABLE_COMMENTS = {
    FACT: "Fact: one row per product order line (sales and cancellations), 2009-12-01 to 2011-12-09. Product lines only, so SUM(revenue) is net revenue. customer_id -1 = guest or unknown. Join to dim_date on date, dim_customer on customer_id, dim_product on stock_code, dim_country on country.",
    DIM_DATE: "Dimension: one row per calendar day 2009-12-01 to 2011-12-09, with central London weather and England bank holidays. The shop is closed on Saturdays, bank holidays and 24 to 31 December.",
    DIM_CUSTOMER: "Dimension: one row per customer, plus customer_id -1 for guest or unknown buyers. home_country is the country on most of the customer lines.",
    DIM_PRODUCT: "Dimension: one row per stock code. description is the name used on most order lines (596 products were renamed over time).",
    DIM_COUNTRY: "Dimension: one row per customer country, with a display name and a region (EU membership as in 2009 to 2011).",
}
COLUMN_COMMENTS = {
    FACT: {
        "line_id": "Order line key, the same id as in the MySQL source and every layer",
        "invoice": "Invoice number; starts with C for a cancellation",
        "invoice_date": "Date and time of the invoice (UK local time)",
        "date": "Invoice date, key to dim_date",
        "customer_id": "Key to dim_customer; -1 when the customer is unknown (guest)",
        "stock_code": "Key to dim_product",
        "country": "Customer country on this order line, key to dim_country",
        "quantity": "Units; negative on cancellations",
        "price": "Unit price in GBP on this line (prices change over time, so price is kept per line)",
        "revenue": "quantity * price in GBP; negative on cancellations. SUM(revenue) = net revenue",
        "is_cancellation": "True when the invoice starts with C",
    },
    DIM_DATE: {
        "date": "Calendar day, key",
        "year_quarter": "Quarter label, e.g. Q4 2010",
        "year_month": "Month label, e.g. 2010-12",
        "day_of_week": "1 = Monday to 7 = Sunday",
        "is_weekend": "True on Saturday and Sunday",
        "is_trading_day": "True when the shop made at least one sale that day",
        "is_partial_quarter": "True in Q4 2009 and Q4 2011, which the data covers only in part",
        "is_snapshot_date": "True on the four quarter-end days used for customer snapshots",
        "temp_max_c": "Maximum air temperature in London, degrees C",
        "temp_mean_c": "Mean air temperature in London, degrees C",
        "precipitation_mm": "Total precipitation in London, mm",
        "rain_mm": "Rain only in London, mm",
        "sunshine_hours": "Hours of sunshine in London",
        "is_wet_day": "True when precipitation is 1 mm or more",
        "is_bank_holiday": "True on an England bank holiday",
        "holiday_name": "Name of the bank holiday, NULL otherwise",
    },
    DIM_CUSTOMER: {
        "customer_id": "Customer key; -1 = guest or unknown",
        "customer_label": "Readable name: Customer 12345, or Guest or unknown",
        "is_unknown": "True only for the -1 row",
        "home_country": "Country on most of the customer lines (13 customers ordered from two countries)",
        "country_count": "Number of countries the customer ordered from",
        "first_order_date": "Date of the first product sale",
        "last_order_date": "Date of the last product sale",
    },
    DIM_PRODUCT: {
        "stock_code": "Product key, upper-case",
        "description": "Product name used on most order lines; a tie goes to the most recent name",
        "name_count": "Number of different names the product had",
        "first_sold_date": "Date of the first sale",
        "last_sold_date": "Date of the last sale",
    },
    DIM_COUNTRY: {
        "country": "Country as written in the source data, key",
        "country_name": "Display name (EIRE = Ireland, RSA = South Africa, USA = United States)",
        "region": "United Kingdom, EU, Europe outside the EU, Rest of world, or Unknown",
        "is_uk": "True for the United Kingdom",
    },
}
for table, text in TABLE_COMMENTS.items():
    spark.sql(f"COMMENT ON TABLE {table} IS '{text}'")
for table, cols in COLUMN_COMMENTS.items():
    for col, text in cols.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{col}` COMMENT '{text}'")

# COMMAND ----------

# Declare the keys in Unity Catalog: a primary key on each table, a foreign key from the fact to
# each dimension. Key columns must be NOT NULL first.
PRIMARY_KEYS = {FACT: "line_id", DIM_DATE: "date", DIM_CUSTOMER: "customer_id",
                DIM_PRODUCT: "stock_code", DIM_COUNTRY: "country"}
FOREIGN_KEYS = {"date": DIM_DATE, "customer_id": DIM_CUSTOMER, "stock_code": DIM_PRODUCT, "country": DIM_COUNTRY}

for table, key in PRIMARY_KEYS.items():
    short = table.split(".")[-1]
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{key}` SET NOT NULL")
    spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT pk_{short} PRIMARY KEY (`{key}`)")
for col, dim in FOREIGN_KEYS.items():
    spark.sql(f"ALTER TABLE {FACT} ALTER COLUMN `{col}` SET NOT NULL")
    spark.sql(f"ALTER TABLE {FACT} ADD CONSTRAINT fk_fact_{dim.split('.')[-1]} "
              f"FOREIGN KEY (`{col}`) REFERENCES {dim}(`{PRIMARY_KEYS[dim]}`)")
print("Declared 5 primary keys and 4 foreign keys")

# COMMAND ----------

# Checks: rows as written beforehand, unique keys, no orphans, and the money survives every join
f = spark.table(FACT)
checks = {}
for table, expected in EXPECTED_ROWS.items():
    rows = spark.table(table).count()
    checks[f"{table.split('.')[-1]}: {expected:,} rows"] = rows == expected
    checks[f"{table.split('.')[-1]}: key unique"] = spark.table(table).select(PRIMARY_KEYS[table]).distinct().count() == rows

for col, dim in FOREIGN_KEYS.items():
    orphans = f.join(spark.table(dim), col, "left_anti").count()
    checks[f"no orphans: fact.{col} -> {dim.split('.')[-1]}"] = orphans == 0

fact_total = f.select(F.sum("revenue")).first()[0]
silver_total = spark.table(SILVER).filter("line_type = 'product'").select(F.sum("revenue")).first()[0]
joined_total = (f.join(spark.table(DIM_DATE), "date").join(spark.table(DIM_CUSTOMER), "customer_id")
                 .join(spark.table(DIM_PRODUCT), "stock_code").join(spark.table(DIM_COUNTRY), "country")
                 .select(F.sum("revenue")).first()[0])
checks["fact total = silver product total = £18,927,399.067"] = fact_total == silver_total == EXPECTED_TOTAL
checks["fact joined to all 4 dimensions keeps the full total"] = joined_total == fact_total

for name, ok in checks.items():
    print(f"{'PASS' if ok else 'FAIL'}  {name}")
assert all(checks.values()), "Star schema checks failed: " + ", ".join(n for n, ok in checks.items() if not ok)

# COMMAND ----------

# What M3 protects: the unknown member's share, and what an empty key would have lost in a join
guest = f.filter(F.col("customer_id") == UNKNOWN_CUSTOMER).agg(F.count("*").alias("lines"), F.sum("revenue").alias("revenue")).first()
print(f"Guest or unknown: {guest.lines:,} lines, £{guest.revenue:,} ({guest.revenue / fact_total:.1%} of net revenue), kept in every join")

# M4 in numbers: how many products and customers had more than one value
renamed = spark.table(DIM_PRODUCT).filter("name_count > 1").count()
two_countries = spark.table(DIM_CUSTOMER).filter("country_count > 1").count()
print(f"Products with more than one name: {renamed:,}; customers with more than one country: {two_countries}")

# COMMAND ----------

# Hand a short summary back to the runner script
import json

dbutils.notebook.exit(json.dumps({
    "rows": {t.split(".")[-1]: spark.table(t).count() for t in EXPECTED_ROWS},
    "fact_total": str(fact_total),
    "joined_total": str(joined_total),
    "guest_lines": guest.lines,
    "guest_revenue": str(guest.revenue),
    "renamed_products": renamed,
    "customers_two_countries": two_countries,
    "checks": "all PASS",
}))
