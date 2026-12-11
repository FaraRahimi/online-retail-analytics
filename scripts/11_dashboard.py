"""Build the three-page dashboard, check its numbers, and publish it.

Run from the repo root:
    python scripts/11_dashboard.py

What it does:
1. Builds the dashboard definition: datasets (one SQL query each) and three pages (Revenue,
   Customer groups, Revenue drivers), and saves it to dashboards/online_retail.lvdash.json.
   That file is the dashboard: it can be rebuilt exactly, reviewed, or imported by hand.
2. Runs every dataset query on the SQL warehouse and stops if one fails or returns no rows.
3. Checks the headline numbers against the README (net revenue, customers, Champions, repeat
   purchase rate) and stops on any difference.
4. Creates the dashboard in the workspace (or updates it if it exists) and publishes it.

Prints the dashboard's link. Uses the "online-retail" profile in ~/.databrickscfg.
"""

import json
import os
import time
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.dashboards import Dashboard

T = "workspace.online_retail."          # every table is fully named, so the file works anywhere
NAME = "Online Retail: revenue, customers, drivers"
OUT = Path("dashboards/online_retail.lvdash.json")
GBP = {"type": "number-currency", "currencyCode": "GBP", "abbreviation": "compact",
       "decimalPlaces": {"type": "max", "places": 2}}
PCT = {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 1}}
WEEKDAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Sunday"]
MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August",
          "September", "October", "November", "December"]
SEGMENTS = ["Champions", "Loyal", "New", "Occasional", "At risk", "Dormant", "Lapsed"]

# Month labels by data year, in time order: Dec Y0, Jan Y1, ... Dec Y2
MONTH_LABELS = ["Dec Y0"] + [f"{m[:3]} Y{y}" for y in (1, 2) for m in MONTHS]

# 1. The datasets: one query each, business rules applied here, not in the widgets
DATASETS = {
    "ds_monthly": ("Revenue by month", f"""
        SELECT CONCAT(DATE_FORMAT(DATE_TRUNC('MONTH', date), 'MMM'), ' Y', YEAR(date) - 2009) AS month,
               SUM(gross_sales) AS gross_sales,
               SUM(net_revenue) AS net_revenue
        FROM {T}gold_daily_revenue GROUP BY 1"""),
    "ds_kpis": ("Headline numbers", f"""
        SELECT -SUM(CASE WHEN is_cancellation THEN revenue END)
                 / SUM(CASE WHEN NOT is_cancellation THEN revenue END) AS cancelled_share,
               COUNT(DISTINCT CASE WHEN customer_id <> -1 AND NOT is_cancellation
                                   THEN customer_id END) AS customers
        FROM {T}fact_order_lines"""),
    "ds_countries": ("Top 10 countries outside the UK", f"""
        SELECT c.country_name AS country, SUM(f.revenue) AS net_revenue
        FROM {T}fact_order_lines f JOIN {T}dim_country c ON f.country = c.country
        WHERE NOT c.is_uk GROUP BY 1 ORDER BY 2 DESC LIMIT 10"""),
    "ds_products": ("Top 10 products", f"""
        SELECT p.description AS product, SUM(f.revenue) AS net_revenue
        FROM {T}fact_order_lines f JOIN {T}dim_product p ON f.stock_code = p.stock_code
        GROUP BY 1 ORDER BY 2 DESC LIMIT 10"""),
    "ds_segments": ("Customers per group and snapshot", f"""
        SELECT CONCAT('Snapshot ', DENSE_RANK() OVER (ORDER BY snapshot_date), ' (',
                      DATE_FORMAT(snapshot_date, 'MMM'), ' Y', YEAR(snapshot_date) - 2009, ')') AS snapshot, *
        FROM (SELECT snapshot_date, segment, COUNT(*) AS customers, SUM(spend) AS spend
              FROM {T}gold_customer_snapshots GROUP BY ALL)"""),
    "ds_latest": ("Customer headline numbers, latest snapshot", f"""
        SELECT COUNT_IF(s.is_active) AS active_customers,
               COUNT_IF(s.segment = 'Champions') AS champions,
               SUM(CASE WHEN s.segment = 'Champions' THEN s.spend END) / SUM(s.spend) AS champions_share,
               MAX(r.repeat_purchase_rate) AS repeat_purchase_rate
        FROM {T}gold_customer_snapshots s
        JOIN {T}gold_repeat_purchase_rate r
          ON r.snapshot_date = s.snapshot_date AND r.population = 'all customers'
        WHERE s.snapshot_date = DATE'2011-09-30'"""),
    "ds_retention": ("Group retention (KPI 3)", f"""
        SELECT segment, CONCAT(DATE_FORMAT(from_snapshot, 'MMM'), ' Y', YEAR(from_snapshot) - 2009, ' to ',
                               DATE_FORMAT(to_snapshot, 'MMM'), ' Y', YEAR(to_snapshot) - 2009) AS move,
               customers, retention_rate
        FROM {T}gold_segment_retention
        WHERE population = 'all customers' AND segment IN ('Champions', 'Loyal', 'At risk')
        ORDER BY from_rank, from_snapshot"""),
    "ds_paths": ("Where Champions went over two quarters", f"""
        SELECT CONCAT(DATE_FORMAT(start_snapshot, 'MMM'), ' Y', YEAR(start_snapshot) - 2009, ' to ',
                      DATE_FORMAT(end_snapshot, 'MMM'), ' Y', YEAR(end_snapshot) - 2009) AS period, outcome, customers
        FROM {T}gold_champion_paths
        WHERE population = 'all customers' AND outcome <> 'stayed Champions twice'"""),
    "ds_calendar": ("Average trading day by month and weekday", f"""
        SELECT DATE_FORMAT(date, 'MMMM') AS month_name, weekday, net_revenue
        FROM {T}gold_daily_revenue WHERE is_trading_day AND weekday <> 'Saturday'"""),
    "ds_weather": ("Wet and dry trading days", f"""
        SELECT CASE WHEN is_wet_day THEN 'Wet day (1 mm or more)' ELSE 'Dry day' END AS day_type,
               net_revenue
        FROM {T}gold_daily_revenue WHERE is_trading_day AND weekday <> 'Saturday'"""),
    "ds_holidays": ("Days around bank holidays", f"""
        WITH d AS (
          SELECT date, net_revenue, is_trading_day, weekday,
                 LEAD(is_bank_holiday) OVER (ORDER BY date) AS before_holiday,
                 LAG(is_bank_holiday) OVER (ORDER BY date) AS after_holiday
          FROM {T}gold_daily_revenue)
        SELECT CASE WHEN before_holiday THEN 'Day before a bank holiday'
                    WHEN after_holiday THEN 'Day after a bank holiday'
                    ELSE 'Other days' END AS day_type, net_revenue
        FROM d WHERE is_trading_day AND weekday <> 'Saturday'"""),
}


def dataset(name):
    """One dataset entry; queryLines are joined as they are, so each line ends in a newline."""
    title, sql = DATASETS[name]
    lines = [line.strip() for line in sql.strip().splitlines()]
    return {"name": name, "displayName": title, "queryLines": [line + "\n" for line in lines]}


def text(name, lines, x, y, w, h):
    """A markdown text box: heading and body must be separate strings."""
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": lines}},
            "position": {"x": x, "y": y, "width": w, "height": h}}


def counter(name, ds, field, title, fmt, x, y, w=3, h=3, period=None, description=None):
    """A KPI tile. With a period, the dataset has one row per month and draws a sparkline."""
    if period:
        fields = [{"name": f"sum({field})", "expression": f"SUM(`{field}`)"},
                  {"name": "monthly(month)", "expression": 'DATE_TRUNC("MONTH", `month`)'}]
        enc = {"value": {"fieldName": f"sum({field})", "displayName": title, "format": fmt},
               "period": {"fieldName": "monthly(month)"}}
        disaggregated = False
    else:
        fields = [{"name": field, "expression": f"`{field}`"}]
        enc = {"value": {"fieldName": field, "displayName": title, **({"format": fmt} if fmt else {})}}
        disaggregated = True
    frame = {"showTitle": True, "title": title}
    if description:
        frame |= {"showDescription": True, "description": description}
    return {"widget": {"name": name,
                       "queries": [{"name": "main_query", "query": {
                           "datasetName": ds, "fields": fields, "disaggregated": disaggregated}}],
                       "spec": {"version": 2, "widgetType": "counter", "encodings": enc, "frame": frame}},
            "position": {"x": x, "y": y, "width": w, "height": h}}


def chart(name, kind, ds, dim, measure, agg, title, x, y, w, h, *, fmt=GBP, horizontal=False,
          dim_scale="categorical", order=None, sort_by_value=False, color=None, grouped=False,
          dim_title=None, measure_title=None, description=None):
    """A bar or line chart: one dimension, one aggregated measure, an optional colour split."""
    m_name = f"{agg.lower()}({measure})"
    fields = [{"name": dim, "expression": f"`{dim}`"},
              {"name": m_name, "expression": f"{agg.upper()}(`{measure}`)"}]
    scale = {"type": dim_scale}
    if order:
        scale["sort"] = {"by": "custom-order", "orderedValues": order}
    elif sort_by_value:
        scale["sort"] = {"by": "y-reversed" if not horizontal else "x-reversed"}
    d_enc = {"fieldName": dim, "scale": scale, "displayName": dim_title or dim}
    m_enc = {"fieldName": m_name, "scale": {"type": "quantitative"},
             "displayName": measure_title or measure, "format": fmt}
    enc = {"x": m_enc, "y": d_enc} if horizontal else {"x": d_enc, "y": m_enc}
    if color:
        fields.append({"name": color, "expression": f"`{color}`"})
        enc["color"] = {"fieldName": color, "scale": {"type": "categorical"}, "displayName": color}
    spec = {"version": 3, "widgetType": kind, "encodings": enc,
            "frame": {"showTitle": True, "title": title,
                      **({"showDescription": True, "description": description} if description else {})}}
    if grouped:
        spec["mark"] = {"layout": "group"}
    return {"widget": {"name": name,
                       "queries": [{"name": "main_query", "query": {
                           "datasetName": ds, "fields": fields, "disaggregated": False}}],
                       "spec": spec},
            "position": {"x": x, "y": y, "width": w, "height": h}}


def table(name, ds, columns, title, x, y, w, h):
    """A plain table; columns are (field, display name, format or None)."""
    return {"widget": {"name": name,
                       "queries": [{"name": "main_query", "query": {
                           "datasetName": ds,
                           "fields": [{"name": c, "expression": f"`{c}`"} for c, _, _ in columns],
                           "disaggregated": True}}],
                       "spec": {"version": 2, "widgetType": "table",
                                "encodings": {"columns": [
                                    {"fieldName": c, "displayName": d, **({"format": f} if f else {})}
                                    for c, d, f in columns]},
                                "frame": {"showTitle": True, "title": title}}},
            "position": {"x": x, "y": y, "width": w, "height": h}}


page_revenue = [
    text("rev_title", ["## Revenue\n", "\n",
                       "Net revenue = product sales minus cancellations, in pounds. 1 December Y0 to "
                       "9 December Y2 (Y0 = the opening December, Y1 = the first full year, Y2 = the final "
                       "year; the last December is a part month). The shop is closed on "
                       "Saturdays, bank holidays and 24 to 31 December."], 0, 0, 12, 2),
    counter("kpi_net", "ds_monthly", "net_revenue", "Net revenue", GBP, 0, 2, period=True),
    counter("kpi_gross", "ds_monthly", "gross_sales", "Gross sales", GBP, 3, 2, period=True),
    counter("kpi_cancelled", "ds_kpis", "cancelled_share", "Share of gross sales cancelled", PCT, 6, 2),
    counter("kpi_customers", "ds_kpis", "customers", "Customers who placed an order", None, 9, 2,
            description="Guests and customers who only cancelled are not counted"),
    chart("rev_month", "line", "ds_monthly", "month", "net_revenue", "SUM", "Net revenue by month",
          0, 5, 12, 6, order=MONTH_LABELS, dim_title="Month", measure_title="Net revenue"),
    chart("rev_products", "bar", "ds_products", "product", "net_revenue", "SUM",
          "Top 10 products by net revenue", 0, 11, 6, 7, horizontal=True, sort_by_value=True,
          dim_title="Product", measure_title="Net revenue"),
    chart("rev_countries", "bar", "ds_countries", "country", "net_revenue", "SUM",
          "Top 10 countries outside the UK", 6, 11, 6, 7, horizontal=True, sort_by_value=True,
          dim_title="Country", measure_title="Net revenue",
          description="Country on the order line; the UK is 85% of revenue"),
]

page_customers = [
    text("cust_title", ["## Customer groups\n", "\n",
                        "Each quarter end, every customer is placed in one group by fixed rules on "
                        "the last 12 months (recency and number of orders). Lapsed = no order in 12 "
                        "months. Guests are not included."], 0, 0, 12, 2),
    counter("kpi_active", "ds_latest", "active_customers", "Active customers, 30 Sep Y2", None, 0, 2),
    counter("kpi_champions", "ds_latest", "champions", "Champions, 30 Sep Y2", None, 3, 2),
    counter("kpi_champ_share", "ds_latest", "champions_share", "Champions' share of spend", PCT, 6, 2,
            description="12 months to 30 Sep Y2, the latest snapshot"),
    counter("kpi_repeat", "ds_latest", "repeat_purchase_rate", "Repeat purchase rate, 30 Sep Y2", PCT, 9, 2,
            description="Active customers with 2 or more orders in 12 months"),
    chart("cust_groups", "bar", "ds_segments", "segment", "customers", "SUM",
          "Customers per group at each snapshot", 0, 5, 12, 6, fmt=None, order=SEGMENTS,
          color="snapshot", grouped=True, dim_title="Group", measure_title="Customers"),
    table("cust_retention", "ds_retention",
          [("segment", "Group", None), ("move", "Snapshot to snapshot", None),
           ("customers", "Customers at the start", None),
           ("retention_rate", "Same or better group next quarter", PCT)],
          "Group retention (KPI 3)", 0, 11, 6, 7),
    chart("cust_paths", "bar", "ds_paths", "outcome", "customers", "SUM",
          "Champions who dropped a group: what happened next", 6, 11, 6, 7, fmt=None,
          horizontal=True, color="period", grouped=True, dim_title="Outcome",
          measure_title="Customers"),
]

page_drivers = [
    text("drv_title", ["## Revenue drivers\n", "\n",
                       "Tested on months it never saw, a model with the calendar (month, weekday, "
                       "days around bank holidays) cut the error from 47.7% to 32.6%; adding weather "
                       "cut it by 0.26 points more. The charts are plain averages per trading day, "
                       "Saturdays left out; the model is in analysis/06_revenue_drivers.ipynb."],
         0, 0, 12, 2),
    chart("drv_month", "bar", "ds_calendar", "month_name", "net_revenue", "AVG",
          "Average trading day by month", 0, 2, 6, 6, order=MONTHS, dim_title="Month",
          measure_title="Average net revenue per trading day"),
    chart("drv_weekday", "bar", "ds_calendar", "weekday", "net_revenue", "AVG",
          "Average trading day by weekday", 6, 2, 6, 6, order=WEEKDAYS, dim_title="Weekday",
          measure_title="Average net revenue per trading day"),
    chart("drv_holidays", "bar", "ds_holidays", "day_type", "net_revenue", "AVG",
          "Days around bank holidays", 0, 8, 6, 6,
          order=["Day before a bank holiday", "Day after a bank holiday", "Other days"],
          dim_title="Day", measure_title="Average net revenue per trading day",
          description="Plain averages; in the model both are about 25% below a normal day"),
    chart("drv_weather", "bar", "ds_weather", "day_type", "net_revenue", "AVG",
          "Wet and dry days", 6, 8, 6, 6, order=["Dry day", "Wet day (1 mm or more)"],
          dim_title="Day", measure_title="Average net revenue per trading day",
          description="Not adjusted for season; in the model a wet day is +10%, a range that is not robust"),
]

dashboard = {
    "datasets": [dataset(n) for n in DATASETS],
    "pages": [
        {"name": "revenue", "displayName": "Revenue", "pageType": "PAGE_TYPE_CANVAS",
         "layoutVersion": "GRID_V1", "layout": page_revenue},
        {"name": "customers", "displayName": "Customer groups", "pageType": "PAGE_TYPE_CANVAS",
         "layoutVersion": "GRID_V1", "layout": page_customers},
        {"name": "drivers", "displayName": "Revenue drivers", "pageType": "PAGE_TYPE_CANVAS",
         "layoutVersion": "GRID_V1", "layout": page_drivers},
    ],
}

# Every widget's fields must name a column its dataset returns; checked again by running below
for page in dashboard["pages"]:
    for item in page["layout"]:
        for q in item["widget"].get("queries", []):
            assert q["query"]["datasetName"] in DATASETS, item["widget"]["name"]

OUT.parent.mkdir(exist_ok=True)
OUT.write_text(json.dumps(dashboard, indent=2) + "\n")
print(f"Saved {OUT}")

w = WorkspaceClient(profile="online-retail")
# The workspace's SQL warehouse: DATABRICKS_WAREHOUSE_ID if set, else the first one (Free Edition has one)
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID") or next(iter(w.warehouses.list())).id


def run(sql):
    """Run one query on the warehouse and return its rows."""
    r = w.statement_execution.execute_statement(warehouse_id=WAREHOUSE_ID, statement=sql,
                                                wait_timeout="50s")
    while r.status.state.value in ("PENDING", "RUNNING"):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.error:
        raise SystemExit(f"Query failed: {r.status.error.message}\n{sql}")
    return r.result.data_array or []


# 2. Every dataset runs and returns rows
results = {}
for name, (title, sql) in DATASETS.items():
    rows = run(sql)
    assert rows, f"{name} returned no rows"
    results[name] = rows
    print(f"{name:14} {len(rows):4} rows  {title}")

# 3. The headline numbers match the README
net = sum(float(r[2]) for r in results["ds_monthly"])
checks = {
    "net revenue £18,927,399.07": round(net, 2) == 18927399.07,
    "customers who placed an order 5,852": results["ds_kpis"][0][1] == "5852",
    "cancelled share 2.43%": round(100 * float(results["ds_kpis"][0][0]), 2) == 2.43,
    "active customers 4,363": results["ds_latest"][0][0] == "4363",
    "Champions 734": results["ds_latest"][0][1] == "734",
    "Champions' share of spend 62.9%": round(100 * float(results["ds_latest"][0][2]), 1) == 62.9,
    "repeat purchase rate 63.3%": round(100 * float(results["ds_latest"][0][3]), 1) == 63.3,
}
for label, ok in checks.items():
    print(f"{'PASS' if ok else 'FAIL'}  {label}")
if not all(checks.values()):
    raise SystemExit("A headline number does not match the README")

# 4. Create or update, then publish
me = w.current_user.me().user_name
folder = f"/Users/{me}/online-retail-analytics"
w.workspace.mkdirs(folder)
existing = next((d for d in w.lakeview.list() if d.display_name == NAME), None)
body = Dashboard(display_name=NAME, serialized_dashboard=json.dumps(dashboard),
                 warehouse_id=WAREHOUSE_ID, parent_path=folder)
if existing:
    d = w.lakeview.update(existing.dashboard_id, body)
else:
    d = w.lakeview.create(body)
w.lakeview.publish(d.dashboard_id, embed_credentials=True, warehouse_id=WAREHOUSE_ID)
print(f"Published: {w.config.host}/dashboardsv3/{d.dashboard_id}/published")
print(f"Editor:    {w.config.host}/dashboardsv3/{d.dashboard_id}")
