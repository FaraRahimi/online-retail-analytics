# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Customer lifecycle: groups at four quarter-ends, and who moved where
# MAGIC
# MAGIC **Input:** the star schema (`fact_order_lines`, `dim_date`, `dim_customer`, from `04_star_schema`).
# MAGIC
# MAGIC **Output:**
# MAGIC
# MAGIC | Table | One row per |
# MAGIC |---|---|
# MAGIC | `gold_customer_snapshots` | customer per snapshot: recency, frequency, spend, group, large-order flag |
# MAGIC | `gold_segment_movement` | pair of snapshots, from group, to group: customers and spend |
# MAGIC | `gold_repeat_purchase_rate` | snapshot and population: KPI 2 |
# MAGIC | `gold_segment_retention` | move, group and population: KPI 3 |
# MAGIC | `gold_champion_paths` | start snapshot, population, outcome: the H1 and belief tests |
# MAGIC
# MAGIC **Rules (README, "Customer lifecycle"):** snapshots 2010-12-31, 2011-03-31, 2011-06-30, 2011-09-30,
# MAGIC each looking back 12 months. Recency: recent (90 days or less), cooling (91 to 180), quiet (181 to 365).
# MAGIC Frequency: invoices in the 12 months. Groups, checked in this order:
# MAGIC
# MAGIC 1. **Lapsed:** no order in the 12 months (but ordered before).
# MAGIC 2. **New:** first order ever in the last 90 days, whatever the number of orders (too early to judge loyalty).
# MAGIC 3. **Champions:** recent, 6+ orders.
# MAGIC 4. **Loyal:** recent with 2 to 5 orders, or cooling with 6+.
# MAGIC 5. **Occasional:** the rest of recent and cooling.
# MAGIC 6. **At risk:** quiet, 2+ orders.
# MAGIC 7. **Dormant:** quiet, 1 order.
# MAGIC
# MAGIC Every customer who has ever ordered is in every later snapshot (C2). Guests (customer -1) are left out.
# MAGIC Every KPI is computed for two populations: all customers, and without large-order customers (D3).

# COMMAND ----------

# Settings: table names, the group ranks, and the numbers written in the README before this code
from decimal import Decimal

CATALOG, SCHEMA = "workspace", "online_retail"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"
FACT, DIM_DATE, DIM_CUSTOMER = T("fact_order_lines"), T("dim_date"), T("dim_customer")
SNAPSHOTS_T, MOVEMENT_T, REPEAT_T, RETENTION_T, PATHS_T = (
    T("gold_customer_snapshots"), T("gold_segment_movement"), T("gold_repeat_purchase_rate"),
    T("gold_segment_retention"), T("gold_champion_paths"))

# Rank for retention: lower is better; New and Occasional share a rank
RANK = {"Champions": 1, "Loyal": 2, "New": 3, "Occasional": 3, "At risk": 4, "Dormant": 5, "Lapsed": 6}
LARGE_ORDER_MEDIAN_GBP = 1000

# Expected (README): active customers, customers with 2+ orders, and flagged customers
EXPECTED_ACTIVE = {"2010-12-31": (4205, 2793), "2011-03-31": (4318, 2747), "2011-06-30": (4313, 2762), "2011-09-30": (4363, 2760)}
EXPECTED_FLAGGED = 184

# COMMAND ----------

# The four snapshot days come from dim_date, so the dates live in one place
from pyspark.sql import functions as F

SNAPSHOT_DAYS = [r.date for r in spark.table(DIM_DATE).filter("is_snapshot_date").orderBy("date").collect()]
assert [str(d) for d in SNAPSHOT_DAYS] == list(EXPECTED_ACTIVE), SNAPSHOT_DAYS

# COMMAND ----------

# Known customers' lines, each customer's first order ever, and the large-order flag (C3):
# median invoice value of £1,000 or more over the whole period, fixed per customer
known = spark.table(FACT).filter(F.col("customer_id") != -1)
sale = ~F.col("is_cancellation")

first_order = known.filter(sale).groupBy("customer_id").agg(F.min("date").alias("first_order_date"))

invoice_values = known.filter(sale).groupBy("customer_id", "invoice").agg(F.sum("revenue").alias("invoice_value"))
large_flag = (invoice_values.groupBy("customer_id")
              .agg(F.expr("percentile(invoice_value, 0.5)").alias("median_invoice_value"))
              .withColumn("is_large_order_customer", F.col("median_invoice_value") >= LARGE_ORDER_MEDIAN_GBP))
print(f"Large-order customers: {large_flag.filter('is_large_order_customer').count()}")

# COMMAND ----------

# One snapshot: every customer who ordered on or before the day, their 12 months, and their group
def snapshot(day):
    s = F.lit(day)
    in_window = (F.col("date") > F.add_months(s, -12)) & (F.col("date") <= s)
    activity = known.filter(in_window).groupBy("customer_id").agg(
        F.max(F.when(sale, F.col("date"))).alias("last_order_date"),
        F.countDistinct(F.when(sale, F.col("invoice"))).alias("frequency"),
        F.sum("revenue").alias("spend"),
    )
    df = (first_order.filter(F.col("first_order_date") <= s)
          .join(activity, "customer_id", "left")
          .join(large_flag, "customer_id", "left")
          .fillna({"frequency": 0})
          .withColumn("spend", F.coalesce(F.col("spend"), F.lit(0).cast("decimal(38,3)")))
          .withColumn("snapshot_date", s)
          .withColumn("recency_days", F.datediff(s, F.col("last_order_date")))
          .withColumn("is_active", F.col("frequency") > 0))
    r, f = F.col("recency_days"), F.col("frequency")
    segment = (F.when(~F.col("is_active"), "Lapsed")
               .when(F.datediff(s, F.col("first_order_date")) <= 90, "New")
               .when((r <= 90) & (f >= 6), "Champions")
               .when(((r <= 90) & (f >= 2)) | ((r <= 180) & (f >= 6)), "Loyal")
               .when(r <= 180, "Occasional")
               .when(f >= 2, "At risk")
               .otherwise("Dormant"))
    rank = F.create_map(*[x for k, v in RANK.items() for x in (F.lit(k), F.lit(v))])
    return (df.withColumn("segment", segment)
              .withColumn("segment_rank", rank[F.col("segment")])
              .select("snapshot_date", "customer_id", "segment", "segment_rank", "is_active",
                      "recency_days", "frequency", "spend", "first_order_date", "last_order_date",
                      "median_invoice_value", "is_large_order_customer"))

# COMMAND ----------

# All four snapshots in one table
from functools import reduce

snapshots = reduce(lambda a, b: a.unionByName(b), [snapshot(d) for d in SNAPSHOT_DAYS])
snapshots.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(SNAPSHOTS_T)
snaps = spark.table(SNAPSHOTS_T)
snaps.groupBy("snapshot_date").pivot("segment", list(RANK)).count().orderBy("snapshot_date").show()

# COMMAND ----------

# Movement between consecutive snapshots: everyone at the later snapshot, with where they were
# before ("Not yet a customer" for first-time buyers in between)
pairs = list(zip(SNAPSHOT_DAYS, SNAPSHOT_DAYS[1:]))

def moves(earlier, later):
    a = snaps.filter(F.col("snapshot_date") == F.lit(earlier)).select(
        "customer_id", F.col("segment").alias("from_segment"), F.col("segment_rank").alias("from_rank"),
        F.col("spend").alias("from_spend"))
    b = snaps.filter(F.col("snapshot_date") == F.lit(later)).select(
        "customer_id", F.col("segment").alias("to_segment"), F.col("segment_rank").alias("to_rank"),
        F.col("spend").alias("to_spend"), "is_large_order_customer")
    return (b.join(a, "customer_id", "left")
            .withColumn("from_snapshot", F.lit(earlier))
            .withColumn("to_snapshot", F.lit(later))
            .withColumn("from_segment", F.coalesce("from_segment", F.lit("Not yet a customer")))
            .withColumn("direction", F.when(F.col("from_rank").isNull(), "entered")
                                     .when(F.col("to_rank") < F.col("from_rank"), "up")
                                     .when(F.col("to_rank") == F.col("from_rank"), "same rank")
                                     .otherwise("down")))

# (no .cache(): serverless compute does not allow it)
customer_moves = reduce(lambda a, b: a.unionByName(b), [moves(e, l) for e, l in pairs])

movement = (customer_moves
            .groupBy("from_snapshot", "to_snapshot", "from_segment", "to_segment", "direction")
            .agg(F.count("*").alias("customers"),
                 F.count_if(~F.coalesce("is_large_order_customer", F.lit(False))).alias("customers_without_large"),
                 F.sum("from_spend").alias("from_spend"),
                 F.sum("to_spend").alias("to_spend")))
movement.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(MOVEMENT_T)

# COMMAND ----------

# KPIs for two populations: all customers, and without large-order customers (D3)
POPULATIONS = {
    "all customers": F.lit(True),
    "without large-order customers": ~F.coalesce(F.col("is_large_order_customer"), F.lit(False)),
}

# KPI 2, repeat purchase rate: customers with 2+ orders / active customers, per snapshot
repeat = reduce(lambda a, b: a.unionByName(b), [
    snaps.filter(keep).groupBy("snapshot_date").agg(
        F.count_if("is_active").alias("active_customers"),
        F.count_if(F.col("frequency") >= 2).alias("repeat_customers"))
    .withColumn("population", F.lit(name))
    for name, keep in POPULATIONS.items()
]).withColumn("repeat_purchase_rate", F.round(F.col("repeat_customers") / F.col("active_customers"), 4))
repeat.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(REPEAT_T)

# KPI 3, segment retention: of a group, the share in the same or a better group one snapshot later
retention = reduce(lambda a, b: a.unionByName(b), [
    customer_moves.filter(keep & (F.col("direction") != "entered"))
    .groupBy("from_snapshot", "to_snapshot", F.col("from_segment").alias("segment"), "from_rank")
    .agg(F.count("*").alias("customers"),
         F.count_if(F.col("to_rank") <= F.col("from_rank")).alias("retained"))
    .withColumn("population", F.lit(name))
    for name, keep in POPULATIONS.items()
]).withColumn("retention_rate", F.round(F.col("retained") / F.col("customers"), 4)).orderBy("from_snapshot", "from_rank")
retention.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(RETENTION_T)

# COMMAND ----------

# The H1 and belief tests: follow Champions over two moves (t -> t+1 -> t+2)
def champion_paths(t0, t1, t2):
    seg = lambda day, name: snaps.filter(F.col("snapshot_date") == F.lit(day)).select(
        "customer_id", F.col("segment").alias(f"seg_{name}"), F.col("segment_rank").alias(f"rank_{name}"),
        *(["is_large_order_customer"] if name == "t0" else []))
    p = seg(t0, "t0").filter("seg_t0 = 'Champions'").join(seg(t1, "t1"), "customer_id").join(seg(t2, "t2"), "customer_id")
    outcome = (F.when(F.col("seg_t1") == "Champions",
                      F.when(F.col("seg_t2") == "Champions", "stayed Champions twice")
                      .otherwise("stayed once, then dropped"))
               .when(F.col("seg_t2") == "Champions", "dropped, then climbed back to Champions")
               .when(F.col("rank_t2") > F.col("rank_t1"), "dropped, then fell further")
               .when(F.col("rank_t2") == F.col("rank_t1"), "dropped, then stayed at that rank")
               .otherwise("dropped, then moved up but not to Champions"))
    return p.withColumn("outcome", outcome).withColumn("start_snapshot", F.lit(t0)).withColumn("end_snapshot", F.lit(t2))

paths = reduce(lambda a, b: a.unionByName(b),
               [champion_paths(*SNAPSHOT_DAYS[i:i + 3]) for i in range(len(SNAPSHOT_DAYS) - 2)])
champion_outcomes = reduce(lambda a, b: a.unionByName(b), [
    paths.filter(keep).groupBy("start_snapshot", "end_snapshot", "outcome").agg(F.count("*").alias("customers"))
    .withColumn("population", F.lit(name))
    for name, keep in POPULATIONS.items()
])
champion_outcomes.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(PATHS_T)

# COMMAND ----------

# Descriptions on the tables (they show in the catalog; Genie reads them)
TABLE_COMMENTS = {
    SNAPSHOTS_T: "One row per customer per quarter-end snapshot (2010-12-31, 2011-03-31, 2011-06-30, 2011-09-30), 12 months back: recency_days, frequency (invoices), spend (net GBP), segment by fixed rules, large-order flag. Guests excluded.",
    MOVEMENT_T: "Customers moving between segments from one snapshot to the next. from_segment Not yet a customer = first order in between. direction: up, same rank, down, entered.",
    REPEAT_T: "KPI 2 per snapshot and population: repeat_purchase_rate = customers with 2+ invoices in 12 months / active customers.",
    RETENTION_T: "KPI 3 per move, segment and population: retention_rate = share of the segment in the same or a better segment one snapshot later. Ranks: Champions 1, Loyal 2, New and Occasional 3, At risk 4, Dormant 5, Lapsed 6.",
    PATHS_T: "Champions followed over two snapshots: how many stayed, dropped and climbed back, or dropped and fell further. Used to test H1 and the belief that the best customers stay loyal on their own.",
}
for table, text in TABLE_COMMENTS.items():
    spark.sql(f"COMMENT ON TABLE {table} IS '{text}'")

# COMMAND ----------

# Checks, against the numbers written in the README before this code
checks = {}
dim_c = spark.table(DIM_CUSTOMER)
for day in SNAPSHOT_DAYS:
    d = str(day)
    one = snaps.filter(F.col("snapshot_date") == F.lit(day))
    rows = one.count()
    should_be_in = dim_c.filter((F.col("customer_id") != -1) & (F.col("first_order_date") <= F.lit(day))).count()
    checks[f"{d}: every customer who ordered by then, exactly once"] = rows == should_be_in == one.select("customer_id").distinct().count()
    checks[f"{d}: no customer without a group"] = one.filter("segment IS NULL").count() == 0

    active = one.filter("is_active").count()
    repeaters = one.filter("frequency >= 2").count()
    checks[f"{d}: active {EXPECTED_ACTIVE[d][0]:,} and 2+ orders {EXPECTED_ACTIVE[d][1]:,}"] = (active, repeaters) == EXPECTED_ACTIVE[d]

    # Spend adds up: groups' spend + lines of customers not in the snapshot yet = fact total for the window
    window = known.filter((F.col("date") > F.add_months(F.lit(day), -12)) & (F.col("date") <= F.lit(day)))
    fact_total = window.select(F.sum("revenue")).first()[0]
    outside = window.join(one.select("customer_id"), "customer_id", "left_anti")
    outside_total = outside.select(F.sum("revenue")).first()[0] or Decimal(0)
    checks[f"{d}: group spend + customers not yet in = fact window total"] = one.select(F.sum("spend")).first()[0] + outside_total == fact_total
    checks[f"{d}: lines outside the snapshot are cancellations only"] = outside.filter(sale).count() == 0

flags = snaps.groupBy("customer_id").agg(F.countDistinct("is_large_order_customer").alias("values"), F.max("is_large_order_customer").alias("flag"))
checks[f"{EXPECTED_FLAGGED} flagged customers in total"] = large_flag.filter("is_large_order_customer").count() == EXPECTED_FLAGGED
checks["a customer's flag never changes between snapshots"] = flags.filter("values > 1").count() == 0

for e, l in pairs:
    earlier_customers = snaps.filter(F.col("snapshot_date") == F.lit(e)).count()
    moved = spark.table(MOVEMENT_T).filter((F.col("from_snapshot") == F.lit(e)) & (F.col("direction") != "entered")).select(F.sum("customers")).first()[0]
    checks[f"movement {e} -> {l} adds up to the customers at {e}"] = moved == earlier_customers

for name, ok in checks.items():
    print(f"{'PASS' if ok else 'FAIL'}  {name}")
assert all(checks.values()), "Lifecycle checks failed: " + ", ".join(n for n, ok in checks.items() if not ok)

# COMMAND ----------

# The results, printed: group sizes and spend share, KPIs, and the two tests
from pyspark.sql import Window

seg_summary = (snaps.groupBy("snapshot_date", "segment", "segment_rank")
               .agg(F.count("*").alias("customers"), F.sum("spend").alias("spend"))
               .withColumn("spend_share", F.round(F.col("spend") / F.sum("spend").over(Window.partitionBy("snapshot_date")), 3))
               .orderBy("snapshot_date", "segment_rank"))
seg_summary.show(40)
spark.table(REPEAT_T).orderBy("population", "snapshot_date").show()
spark.table(RETENTION_T).filter("population = 'all customers'").orderBy("from_snapshot", "from_rank").show(40)
spark.table(PATHS_T).orderBy("population", "start_snapshot", "outcome").show(40, truncate=False)

# COMMAND ----------

# Hand a short summary back to the runner script
import json

def paths_dict(pop):
    rows = spark.table(PATHS_T).filter(F.col("population") == pop).collect()
    out = {}
    for r in rows:
        out.setdefault(str(r.start_snapshot), {})[r.outcome] = r.customers
    return out

dbutils.notebook.exit(json.dumps({
    "segments": {
        str(d): {r.segment: [r.customers, str(r.spend), r.spend_share] for r in seg_summary.filter(F.col("snapshot_date") == F.lit(d)).collect()}
        for d in SNAPSHOT_DAYS},
    "repeat": {f"{r.population} {r.snapshot_date}": r.repeat_purchase_rate for r in spark.table(REPEAT_T).collect()},
    "paths_all": paths_dict("all customers"),
    "paths_without_large": paths_dict("without large-order customers"),
    "checks": "all PASS",
}, default=str))
