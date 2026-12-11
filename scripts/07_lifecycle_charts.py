"""Draw the two customer-lifecycle charts for the README from the gold tables.

Run from the repo root, after databricks/05_customer_lifecycle.py has run:
    python scripts/07_lifecycle_charts.py

Writes:
- docs/charts/lifecycle_customers_vs_spend.png: each group's share of customers and of
  12-month spend at the latest snapshot (2011-09-30).
- docs/charts/lifecycle_champion_drops.png: Champions who dropped one step between
  2011-03-31 and 2011-06-30, and where they were on 2011-09-30 (the H1 test, on the move
  without Christmas in it).

Colours: series slots 1 and 2 of the reference palette, checked with the palette validator
(both pass; orange is below 3:1 contrast, so the key bars carry visible value labels and the
README has the full numbers as a table).
Uses the "online-retail" Databricks profile.
"""

import os
import time
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from databricks.sdk import WorkspaceClient

OUT = Path("docs/charts")
BLUE, ORANGE = "#257de0", "#f47230"            # categorical slots 1 and 2
TEXT, TEXT_2, GRID = "#191919", "#666666", "#e6e6e6"
ORDER = ["Champions", "Loyal", "New", "Occasional", "At risk", "Dormant", "Lapsed"]

w = WorkspaceClient(profile="online-retail")
# The workspace's SQL warehouse: DATABRICKS_WAREHOUSE_ID if set, else the first one (Free Edition has one)
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID") or next(iter(w.warehouses.list())).id


def query(sql):
    """Run SQL on the warehouse; return rows as lists of strings."""
    r = w.statement_execution.execute_statement(warehouse_id=WAREHOUSE_ID, statement=sql, wait_timeout="50s")
    while r.status.state.value in ("PENDING", "RUNNING"):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    assert r.status.state.value == "SUCCEEDED", r.status.error
    return r.result.data_array or []


def style(ax):
    """Recessive axes: no box, light grid on the value axis only, grey tick labels."""
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(colors=TEXT_2, length=0)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


OUT.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"font.size": 10, "text.color": TEXT, "axes.labelcolor": TEXT_2})

# Chart 1: share of customers vs share of spend per group, latest snapshot
rows = query("""
    SELECT segment, COUNT(*) AS customers, SUM(spend) AS spend
    FROM workspace.online_retail.gold_customer_snapshots
    WHERE snapshot_date = DATE'2011-09-30'
    GROUP BY segment""")
data = {seg: (int(c), float(s)) for seg, c, s in rows}
total_c = sum(c for c, _ in data.values())
total_s = sum(s for _, s in data.values())
cust_share = [100 * data[g][0] / total_c for g in ORDER]
spend_share = [max(0.0, 100 * data[g][1] / total_s) for g in ORDER]   # Lapsed spend is a few pounds of returns

fig, ax = plt.subplots(figsize=(8, 4.6), dpi=150)
y = range(len(ORDER))
h = 0.36
ax.barh([i - h / 2 - 0.01 for i in y], cust_share, height=h, color=BLUE, label="Share of customers")
ax.barh([i + h / 2 + 0.01 for i in y], spend_share, height=h, color=ORANGE, label="Share of 12-month spend")
ax.set_yticks(list(y), ORDER)
ax.invert_yaxis()
ax.set_xlim(0, 70)
ax.set_xlabel("% of all customers in the snapshot / % of their net spend")
style(ax)
# Direct labels on the headline group only, plus Loyal (the slipping group)
for i, g in enumerate(ORDER[:2]):
    ax.text(cust_share[i] + 0.8, i - h / 2, f"{cust_share[i]:.0f}%", va="center", color=TEXT, fontsize=9)
    ax.text(spend_share[i] + 0.8, i + h / 2, f"{spend_share[i]:.0f}%", va="center", color=TEXT, fontsize=9)
ax.legend(loc="lower right", frameon=False, labelcolor=TEXT)
fig.suptitle(f"Champions are {cust_share[0]:.0f}% of customers and bring {spend_share[0]:.0f}% of spend",
             x=0.02, ha="left", fontsize=12, fontweight="bold")
fig.tight_layout(rect=(0, 0, 1, 0.9))
fig.text(0.02, 0.905, "Customer groups on 30 Sep Y2 (the latest snapshot), spend over the 12 months before", color=TEXT_2, fontsize=9.5)
fig.savefig(OUT / "lifecycle_customers_vs_spend.png")
plt.close(fig)
print(f"Wrote {OUT / 'lifecycle_customers_vs_spend.png'}")

# Chart 2: Champions who dropped one step (March to June 2011): where were they in September?
rows = query("""
    SELECT outcome, customers FROM workspace.online_retail.gold_champion_paths
    WHERE start_snapshot = DATE'2011-03-31' AND population = 'all customers'
      AND outcome LIKE 'dropped%'""")
outcomes = {o: int(c) for o, c in rows}
labels = {
    "dropped, then fell further": "Fell further",
    "dropped, then stayed at that rank": "Stayed at that rank",
    "dropped, then moved up but not to Champions": "Moved up, not to Champions",
    "dropped, then climbed back to Champions": "Back to Champions",
}
names = list(labels.values())
counts = [outcomes.get(k, 0) for k in labels]
dropped = sum(counts)

fig, ax = plt.subplots(figsize=(8, 3.6), dpi=150)
ax.barh(names, counts, height=0.55, color=BLUE)
ax.invert_yaxis()
style(ax)
ax.set_xlabel("Customers")
for i, c in enumerate(counts):
    ax.text(c + 0.8, i, f"{c} ({100 * c / dropped:.0f}%)", va="center", color=TEXT, fontsize=9)
ax.set_xlim(0, max(counts) * 1.25)
fig.suptitle(f"Of {dropped} Champions who dropped one step, more fell further than came back",
             x=0.02, ha="left", fontsize=12, fontweight="bold")
fig.tight_layout(rect=(0, 0, 1, 0.88))
fig.text(0.02, 0.885, "Champions in March Y2 who had dropped one step by June: their group in September",
         color=TEXT_2, fontsize=9.5)
fig.savefig(OUT / "lifecycle_champion_drops.png")
plt.close(fig)
print(f"Wrote {OUT / 'lifecycle_champion_drops.png'}")
