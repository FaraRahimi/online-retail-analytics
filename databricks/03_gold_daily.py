# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Gold: daily revenue with London weather and England bank holidays
# MAGIC
# MAGIC **Input:**
# MAGIC - `workspace.online_retail.silver_order_lines` (from `02_silver`)
# MAGIC - the reference files in `/Volumes/workspace/online_retail/landing/reference/`
# MAGIC   (from `scripts/05_fetch_reference_data.py`): London daily weather (Open-Meteo) and
# MAGIC   England bank holidays (`holidays` package)
# MAGIC
# MAGIC **Output:**
# MAGIC - `ref_weather_london_daily` and `ref_bank_holidays_england`: the reference files as tables
# MAGIC   (Phase 4 reuses them for the date dimension).
# MAGIC - `gold_daily_revenue`: **one row per calendar day**, 2009-12-01 to 2011-12-09, including days
# MAGIC   the shop did not trade (revenue 0, `is_trading_day` false), so a closed day is never
# MAGIC   mistaken for a missing one. This is the input for the revenue-drivers question (Phase 6).
# MAGIC
# MAGIC **Revenue here means product lines only** (`line_type = 'product'`, rule S7).
# MAGIC Net revenue = gross sales + cancellations (cancellations are negative), on the day each line happened.

# COMMAND ----------

# Settings: table names, file locations and the date range of the order data
CATALOG = "workspace"
SCHEMA = "online_retail"
SILVER = f"{CATALOG}.{SCHEMA}.silver_order_lines"
REF = f"/Volumes/{CATALOG}/{SCHEMA}/landing/reference"
WEATHER = f"{CATALOG}.{SCHEMA}.ref_weather_london_daily"
HOLIDAYS = f"{CATALOG}.{SCHEMA}.ref_bank_holidays_england"
GOLD = f"{CATALOG}.{SCHEMA}.gold_daily_revenue"

FIRST_DAY, LAST_DAY = "2009-12-01", "2011-12-09"
EXPECTED_DAYS = 739
EXPECTED_HOLIDAYS = 21

# COMMAND ----------

# Save the two reference files as tables, unchanged
from pyspark.sql import functions as F

for path, table in [(f"{REF}/weather_london_daily.parquet", WEATHER), (f"{REF}/bank_holidays_england.parquet", HOLIDAYS)]:
    spark.read.parquet(path).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
spark.sql(f"COMMENT ON TABLE {WEATHER} IS 'Daily weather in central London (Open-Meteo historical archive), local days. Proxy for UK customers: 92% of order lines are from the UK.'")
spark.sql(f"COMMENT ON TABLE {HOLIDAYS} IS 'England bank holidays from the holidays Python package, including observed weekdays and the 2011-04-29 royal wedding.'")
print(f"Saved {WEATHER} and {HOLIDAYS}")

# COMMAND ----------

# One row per calendar day, so days without orders are still there
calendar = spark.sql(f"SELECT explode(sequence(DATE'{FIRST_DAY}', DATE'{LAST_DAY}', INTERVAL 1 DAY)) AS date")

# COMMAND ----------

# Product revenue per day: sales and cancellations kept apart, then added up
products = spark.table(SILVER).filter(F.col("line_type") == "product")
sale = ~F.col("is_cancellation")

daily = products.groupBy(F.col("invoice_day").alias("date")).agg(
    F.countDistinct(F.when(sale, F.col("invoice"))).alias("invoices"),
    F.countDistinct(F.when(sale, F.col("customer_id"))).alias("customers"),
    F.count(F.when(sale, True)).alias("product_lines"),
    F.sum(F.when(sale, F.col("quantity"))).alias("units_sold"),
    F.sum(F.when(sale, F.col("revenue"))).alias("gross_sales"),
    F.sum(F.when(~sale, F.col("revenue"))).alias("cancellations"),
    F.sum("revenue").alias("net_revenue"),
)

# COMMAND ----------

# Join calendar, revenue, weather and holidays; a day with no orders gets 0, not NULL
zero_if_missing = ["invoices", "customers", "product_lines", "units_sold", "gross_sales", "cancellations", "net_revenue"]

gold = (
    calendar
    .join(daily, "date", "left")
    .join(spark.table(WEATHER), "date", "left")
    .join(spark.table(HOLIDAYS), "date", "left")
    .fillna(0, subset=zero_if_missing)
    .select(
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        ((F.dayofweek("date") + 5) % 7 + 1).alias("day_of_week"),   # 1 = Monday ... 7 = Sunday
        F.date_format("date", "EEEE").alias("weekday"),
        (F.col("invoices") > 0).alias("is_trading_day"),
        # Q4 2009 starts on 1 Dec and Q4 2011 stops on 9 Dec: not full quarters
        (((F.year("date") == 2009) | (F.year("date") == 2011)) & (F.quarter("date") == 4)).alias("is_partial_quarter"),
        *zero_if_missing,
        "temp_max_c",
        "temp_mean_c",
        "precipitation_mm",
        "rain_mm",
        "sunshine_hours",
        (F.col("precipitation_mm") >= 1).alias("is_wet_day"),        # Met Office "wet day": 1 mm or more
        F.col("holiday_name").isNotNull().alias("is_bank_holiday"),
        "holiday_name",
    )
    .orderBy("date")
)

# COMMAND ----------

# Save gold, with a table description and column descriptions (Genie reads them in Phase 7)
gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD)
spark.sql(f"""COMMENT ON TABLE {GOLD} IS
  'Gold: one row per calendar day 2009-12-01 to 2011-12-09. Product revenue only (line_type = product). net_revenue = gross_sales + cancellations, in GBP. Days without orders have 0 and is_trading_day = false. Weather is central London.'""")

column_comments = {
    "date": "Calendar day (UK local)",
    "day_of_week": "1 = Monday to 7 = Sunday",
    "is_trading_day": "True when at least one sales invoice was made that day; the shop is closed on Saturdays",
    "is_partial_quarter": "True in Q4 2009 and Q4 2011, which the data covers only in part",
    "invoices": "Number of sales invoices with product lines (cancellations not counted)",
    "customers": "Number of known customers with a sales invoice that day",
    "product_lines": "Number of product sale lines",
    "units_sold": "Units on product sale lines",
    "gross_sales": "Product sales in GBP, before cancellations",
    "cancellations": "Product cancellations in GBP, zero or negative, on the day the cancellation happened",
    "net_revenue": "gross_sales + cancellations, in GBP. The main revenue KPI",
    "temp_max_c": "Maximum air temperature in London, degrees C",
    "temp_mean_c": "Mean air temperature in London, degrees C",
    "precipitation_mm": "Total precipitation in London (rain, snow as water), mm",
    "rain_mm": "Rain only in London, mm",
    "sunshine_hours": "Hours of sunshine in London",
    "is_wet_day": "True when precipitation is 1 mm or more (Met Office wet day)",
    "is_bank_holiday": "True on an England bank holiday (including observed weekdays)",
    "holiday_name": "Name of the bank holiday, NULL otherwise",
}
for col, text in column_comments.items():
    spark.sql(f"ALTER TABLE {GOLD} ALTER COLUMN {col} COMMENT '{text}'")
print(f"Saved {GOLD}")

# COMMAND ----------

# Checks: one row per day with no gaps, the money equals silver, nothing missing in weather
g = spark.table(GOLD)
stats = g.agg(
    F.count("*").alias("rows"),
    F.countDistinct("date").alias("dates"),
    F.min("date").alias("first"),
    F.max("date").alias("last"),
    F.sum("net_revenue").alias("net"),
    F.sum("gross_sales").alias("gross"),
    F.sum("cancellations").alias("cancel"),
    F.count_if(F.col("temp_max_c").isNull() | F.col("precipitation_mm").isNull()).alias("missing_weather"),
    F.count_if("is_bank_holiday").alias("holidays"),
    F.count_if("is_trading_day").alias("trading_days"),
    F.count_if(F.col("is_trading_day") & (F.col("day_of_week") == 6)).alias("saturdays_traded"),
).first()

silver_net = products.select(F.sum("revenue")).first()[0]
silver_sale_days = products.filter(sale).select("invoice_day").distinct().count()

checks = {
    f"{EXPECTED_DAYS} rows, one per day": stats.rows == stats.dates == EXPECTED_DAYS,
    "first and last day": (str(stats.first), str(stats.last)) == (FIRST_DAY, LAST_DAY),
    "net revenue = silver product revenue (exact)": stats.net == silver_net,
    "gross + cancellations = net": stats.gross + stats.cancel == stats.net,
    "no day without weather": stats.missing_weather == 0,
    f"{EXPECTED_HOLIDAYS} bank holidays": stats.holidays == EXPECTED_HOLIDAYS,
    "trading days = days with a sale in silver": stats.trading_days == silver_sale_days,
}
for name, ok in checks.items():
    print(f"{'PASS' if ok else 'FAIL'}  {name}")
print(f"Net revenue £{stats.net:,} = gross £{stats.gross:,} + cancellations £{stats.cancel:,}")
print(f"Trading days: {stats.trading_days} of {stats.rows}; Saturdays traded: {stats.saturdays_traded}")
assert all(checks.values()), "Gold checks failed: " + ", ".join(n for n, ok in checks.items() if not ok)

# COMMAND ----------

# A first look, not an answer: which bank holidays did the shop trade on? (Phase 6 does the analysis)
g.filter("is_bank_holiday").select("date", "weekday", "holiday_name", "is_trading_day", "net_revenue").orderBy("date").show(25, truncate=False)

# COMMAND ----------

# Hand a short summary back to the runner script
import json

dbutils.notebook.exit(json.dumps({
    "rows": stats.rows,
    "trading_days": stats.trading_days,
    "saturdays_traded": stats.saturdays_traded,
    "net_revenue": str(stats.net),
    "gross_sales": str(stats.gross),
    "cancellations": str(stats.cancel),
    "bank_holidays": stats.holidays,
    "bank_holidays_traded": g.filter("is_bank_holiday AND is_trading_day").count(),
    "checks": "all PASS",
}))
