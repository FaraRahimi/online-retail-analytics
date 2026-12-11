"""Reconcile the pipeline, day by day: MySQL -> bronze -> silver -> gold.

Run from the repo root, after the lakehouse is built (scripts/04_run_notebook.py, all three):
    python scripts/06_reconcile.py

What it does (decisions R1 to R4 in the README, "Reconciliation"):
- Hop 1, the copy: sql/reconcile/daily_metrics.sql runs UNCHANGED on MySQL raw_order_lines and
  on Databricks bronze_order_lines; 7 metrics compared per day.
- Hop 2, the cleaning: the same query on bronze, and on silver + rejected added together;
  the 5 metrics that can be added up, compared per day.
- Hop 3, the summary: daily product revenue rebuilt from silver vs gold_daily_revenue;
  6 metrics compared on all 739 calendar days (a day without orders counts as 0).
- Hop 4, the star schema: the same daily query on silver's product lines and on
  fact_order_lines (customer -1 turned back into "no customer"); all 7 metrics per day.
- Keys: every line_id exactly once, in MySQL, bronze, and silver + rejected.
- Every comparison is exact (Python Decimal, no tolerance). A difference is "explained" only
  when a test proves its cause (issue I-1); anything else is "unexplained".

Self-test (does the check catch errors?):
    python scripts/06_reconcile.py --self-test
reads bronze through a copy with two planted errors (line 500000 deleted, the price of line 1
raised by 0.001) and passes only if hop 1 flags both as unexplained. Writes no files.

Writes docs/reconciliation/daily_results.csv (one row per hop, day and metric) and
docs/reconciliation/summary.md, and exits with an error if anything is unexplained.
Uses MYSQL_URL (default: local root, no password) and the "online-retail" Databricks profile.
"""

import csv
import os
import sys
import time
from collections import Counter
from datetime import date
from decimal import Decimal
from pathlib import Path

from databricks.sdk import WorkspaceClient
from sqlalchemy import create_engine, text

SQL = Path("sql/reconcile")
OUT = Path("docs/reconciliation")

MYSQL_TABLE = "raw_order_lines"
BRONZE = "workspace.online_retail.bronze_order_lines"
SILVER = "workspace.online_retail.silver_order_lines"
REJECTED = "workspace.online_retail.silver_rejected_lines"
FACT = "workspace.online_retail.fact_order_lines"

N = 1_044_848
EXPECTED_KEYS = {"id_rows": N, "distinct_ids": N, "min_id": 1, "max_id": N, "sum_ids": N * (N + 1) // 2}

ALL_METRICS = ["order_lines", "revenue", "units", "invoices", "cancellation_lines", "lines_without_customer", "stock_codes"]
ADDITIVE = ["order_lines", "revenue", "units", "cancellation_lines", "lines_without_customer"]
GOLD_METRICS = ["net_revenue", "gross_sales", "cancellations", "units_sold", "product_lines", "invoices"]

SELF_TEST = "--self-test" in sys.argv
if SELF_TEST:
    # Two planted errors: one row missing, one price off by a tenth of a penny
    BRONZE = (f"(SELECT line_id, invoice, stock_code, description, quantity, invoice_date, "
              f"CASE WHEN line_id = 1 THEN price + 0.001 ELSE price END AS price, customer_id, country "
              f"FROM {BRONZE} WHERE line_id <> 500000) AS planted")

engine = create_engine(os.environ.get("MYSQL_URL", "mysql+pymysql://root@localhost/online_retail"))
w = WorkspaceClient(profile="online-retail")
# The workspace's SQL warehouse: DATABRICKS_WAREHOUSE_ID if set, else the first one (Free Edition has one)
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID") or next(iter(w.warehouses.list())).id


def sql_file(name, table=None):
    """Read a query from sql/reconcile/, filling in the table name if the query has one."""
    query = (SQL / name).read_text()
    return query.replace("{table}", table) if table else query


def as_decimal(value):
    """Both engines' numbers as exact Decimals (Databricks returns text, MySQL ints/Decimals)."""
    return None if value is None else Decimal(str(value))


def mysql(query):
    """Run a query on MySQL; return a list of dicts with the day as text."""
    with engine.connect() as conn:
        rows = conn.execute(text(query)).mappings().all()
    return [{k: (str(v) if k == "day" else as_decimal(v)) for k, v in r.items()} for r in rows]


def databricks(query):
    """Run a query on the Databricks SQL warehouse; return a list of dicts with the day as text."""
    r = w.statement_execution.execute_statement(warehouse_id=WAREHOUSE_ID, statement=query, wait_timeout="50s")
    while r.status.state.value in ("PENDING", "RUNNING"):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state.value != "SUCCEEDED":
        sys.exit(f"Databricks query failed: {r.status.error.message if r.status.error else r.status.state}")
    assert (r.manifest.total_chunk_count or 1) == 1, "Result came in several chunks; read them all"
    cols = [c.name for c in r.manifest.schema.columns]
    return [{k: (v if k == "day" else as_decimal(v)) for k, v in zip(cols, row)} for row in (r.result.data_array or [])]


def by_day(rows):
    return {r["day"]: r for r in rows}


results = []   # one dict per hop, day and metric


def compare(hop, left, right, metrics, missing_is_zero=False, explain=None):
    """Compare two {day: row} results exactly, metric by metric, and record every row."""
    for day in sorted(set(left) | set(right)):
        for m in metrics:
            zero = Decimal(0) if missing_is_zero else None
            lv = left[day][m] if day in left else zero
            rv = right[day][m] if day in right else zero
            diff = None if lv is None or rv is None else rv - lv
            if diff == 0:
                status, note = "match", ""
            elif explain and diff is not None and (reason := explain(day, m, diff)):
                status, note = "explained", reason
            else:
                status, note = "unexplained", "missing day" if diff is None else ""
            results.append({"hop": hop, "day": day, "metric": m, "left": lv, "right": rv,
                            "difference": diff, "status": status, "explanation": note})


# Hop 1, the copy: MySQL vs bronze, all 7 metrics, same query text
print("Hop 1: MySQL vs bronze ...")
mysql_daily = by_day(mysql(sql_file("daily_metrics.sql", MYSQL_TABLE)))
bronze_daily = by_day(databricks(sql_file("daily_metrics.sql", BRONZE)))

# Issue I-1 test: on each day, the stock code gap must equal the number of extra spellings sold
extra_spellings = {r["day"]: r["extra_spellings"] for r in databricks(sql_file("two_spelling_codes.sql"))}


def explain_i1(day, metric, diff):
    if metric == "stock_codes" and diff == extra_spellings.get(day, 0):
        return f"I-1: {diff} code(s) sold in two letter cases that day; MySQL's collation counts them once"
    return None


compare("1 MySQL vs bronze", mysql_daily, bronze_daily, ALL_METRICS, explain=explain_i1)

if SELF_TEST:
    # Which days hold the two planted rows, and what must the check report for them?
    planted = {int(r["line_id"]): r for r in databricks(
        "SELECT line_id, CAST(DATE(invoice_date) AS STRING) AS day, quantity "
        "FROM workspace.online_retail.bronze_order_lines WHERE line_id IN (1, 500000)")}
    must_catch = {
        (planted[1]["day"], "revenue", Decimal("0.001") * planted[1]["quantity"]),
        (planted[500000]["day"], "order_lines", Decimal(-1)),
    }
    flagged = [r for r in results if r["status"] == "unexplained"]
    for r in flagged:
        print(f"  flagged: {r['day']} {r['metric']:24} MySQL {r['left']}  bronze {r['right']}  difference {r['difference']}")
    caught = {(r["day"], r["metric"], r["difference"]) for r in flagged}
    missed = must_catch - caught
    if missed:
        sys.exit(f"Self-test FAILED: planted errors not caught: {missed}")
    print(f"Self-test passed: both planted errors caught ({len(flagged)} unexplained rows), exact to £0.001.")
    sys.exit(0)

# Hop 2, the cleaning: bronze vs silver + rejected, additive metrics only
print("Hop 2: bronze vs silver + rejected ...")
silver_daily = by_day(databricks(sql_file("daily_metrics.sql", SILVER)))
rejected_daily = by_day(databricks(sql_file("daily_metrics.sql", REJECTED)))
recombined = {
    day: {m: (silver_daily.get(day, {}).get(m) or 0) + (rejected_daily.get(day, {}).get(m) or 0) for m in ADDITIVE}
    for day in set(silver_daily) | set(rejected_daily)
}
compare("2 bronze vs silver+rejected", bronze_daily, recombined, ADDITIVE)

# Hop 3, the summary: silver product lines vs gold, every calendar day
print("Hop 3: silver vs gold ...")
silver_product = by_day(databricks(sql_file("silver_daily_product.sql")))
gold = by_day(databricks(sql_file("gold_daily_product.sql")))
compare("3 silver vs gold", silver_product, gold, GOLD_METRICS, missing_is_zero=True)

# Hop 4, the star schema: silver product lines vs the fact table, all 7 metrics per day.
# The fact stores unknown customers as -1 (decision M3); NULLIF turns them back into NULL, so
# "lines without customer" must still match silver exactly.
print("Hop 4: silver product lines vs fact ...")
silver_products = by_day(databricks(sql_file("daily_metrics.sql", f"(SELECT * FROM {SILVER} WHERE line_type = 'product') AS p")))
fact_daily = by_day(databricks(sql_file("daily_metrics.sql",
    f"(SELECT invoice, invoice_date, quantity, price, stock_code, NULLIF(customer_id, -1) AS customer_id FROM {FACT}) AS f")))
compare("4 silver vs fact", silver_products, fact_daily, ALL_METRICS)

# Keys: every line_id exactly once on each side
print("Keys ...")
keys = {
    "MySQL raw_order_lines": mysql(sql_file("line_id_keys.sql", MYSQL_TABLE))[0],
    "bronze_order_lines": databricks(sql_file("line_id_keys.sql", BRONZE))[0],
    "silver + rejected": databricks(sql_file("line_id_keys.sql",
                                             f"(SELECT line_id FROM {SILVER} UNION ALL SELECT line_id FROM {REJECTED}) AS ids"))[0],
}
key_ok = {name: all(got[k] == v for k, v in EXPECTED_KEYS.items()) for name, got in keys.items()}

# Reports carry day numbers, not calendar dates: Day 1 is the first day of data (1 December, Y0)
FIRST_DAY = date(2009, 12, 1)
for r in results:
    r["day"] = f"Day {(date.fromisoformat(r['day']) - FIRST_DAY).days + 1}"

# Write the full day-by-metric result
OUT.mkdir(parents=True, exist_ok=True)
with (OUT / "daily_results.csv").open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=list(results[0]))
    writer.writeheader()
    writer.writerows(results)

# Summary: rows per hop and status, the key checks, and every explained difference
counts = Counter((r["hop"], r["status"]) for r in results)
hops = sorted({r["hop"] for r in results})
days = {hop: len({r["day"] for r in results if r["hop"] == hop}) for hop in hops}
unexplained = sum(1 for r in results if r["status"] == "unexplained")
explained = [r for r in results if r["status"] == "explained"]

lines = [
    "# Reconciliation result",
    "",
    "Generated by `scripts/06_reconcile.py`. Every comparison is exact (no tolerance). Full",
    "day-by-metric detail: `daily_results.csv`. Causes: `issue_log.md`. Days are numbered from",
    "the first day of data (Day 1 = 1 December, Y0; see the README's Data source).",
    "",
    "| Hop | Days | Comparisons | Match | Explained | Unexplained |",
    "|---|---|---|---|---|---|",
]
for hop in hops:
    total = sum(v for (h, _), v in counts.items() if h == hop)
    lines.append(f"| {hop} | {days[hop]} | {total:,} | {counts[(hop, 'match')]:,} | "
                 f"{counts[(hop, 'explained')]:,} | {counts[(hop, 'unexplained')]:,} |")
lines += ["", "| Keys (line_id) | Rows | Distinct | Min | Max | Sum | Result |", "|---|---|---|---|---|---|---|"]
for name, got in keys.items():
    lines.append(f"| {name} | {got['id_rows']:,} | {got['distinct_ids']:,} | {got['min_id']:,} | "
                 f"{got['max_id']:,} | {got['sum_ids']:,} | {'PASS' if key_ok[name] else 'FAIL'} |")
lines += ["", f"Expected for every key row: {N:,} ids, all distinct, 1 to {N:,}, sum {EXPECTED_KEYS['sum_ids']:,}.",
          "", f"**Unexplained differences: {unexplained}.**", ""]
if explained:
    lines += ["## Explained differences", "", "| Hop | Day | Metric | MySQL | Bronze | Difference | Cause |", "|---|---|---|---|---|---|---|"]
    lines += [f"| {r['hop']} | {r['day']} | {r['metric']} | {r['left']} | {r['right']} | +{r['difference']} | I-1 |" for r in explained]
(OUT / "summary.md").write_text("\n".join(lines) + "\n")

# Print the same summary, and fail loudly if anything is not accounted for
print()
print("\n".join(lines[5:5 + len(hops) + 2 + 2 + len(keys) + 4]))
if unexplained or not all(key_ok.values()):
    sys.exit(f"Reconciliation NOT clean: {unexplained} unexplained difference(s), keys {key_ok}")
print("Reconciliation clean: every difference explained, every key present once.")
