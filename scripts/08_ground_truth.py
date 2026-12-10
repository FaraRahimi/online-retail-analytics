"""Work out the correct answer to each Genie test question, before Genie is asked.

Run from the repo root:
    python scripts/08_ground_truth.py

What it does:
1. Reads genie/questions.csv: 40 questions (20 simple, 20 that need a business rule), each
   with the SQL that answers it correctly.
2. Runs each query on the SQL warehouse, against the gold tables in workspace.online_retail.
3. Checks that each query returns exactly one value, then writes it to the `answer` column.

The answers are then checked by hand against the numbers already in the README, and the
file is committed before the Genie space exists, so the test cannot be bent to fit Genie.
Uses the "online-retail" profile in ~/.databrickscfg (see scripts/00_check_databricks.py).
"""

import csv
import os
import sys
import time
from pathlib import Path

from databricks.sdk import WorkspaceClient

QUESTIONS = Path("genie/questions.csv")

w = WorkspaceClient(profile="online-retail")
# The workspace's SQL warehouse: DATABRICKS_WAREHOUSE_ID if set, else the first one (Free Edition has one)
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID") or next(iter(w.warehouses.list())).id


def run(sql):
    """Run one query on the warehouse and return its rows."""
    r = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE_ID, statement=sql, wait_timeout="50s",
        catalog="workspace", schema="online_retail")
    # Long queries come back still running: wait for them
    while r.status.state.value in ("PENDING", "RUNNING"):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.error:
        raise RuntimeError(r.status.error.message)
    return r.result.data_array or []


# 1. Read the questions
with QUESTIONS.open(newline="") as f:
    rows = list(csv.DictReader(f))
fields = list(rows[0].keys())

# 2. and 3. One query per question; each must give exactly one value
problems = []
for q in rows:
    result = run(q["ground_truth_sql"])
    if len(result) != 1 or len(result[0]) != 1 or result[0][0] is None:
        problems.append(f"{q['id']}: expected one value, got {result}")
        continue
    q["answer"] = result[0][0]
    print(f"{q['id']}  {q['answer']:>16}  {q['question']}")

if problems:
    print("\n".join(problems))
    sys.exit(1)

# Write the answers back into the same file
with QUESTIONS.open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fields)
    writer.writeheader()
    writer.writerows(rows)

counts = {t: sum(q["type"] == t for q in rows) for t in ("simple", "rule")}
print(f"\n{len(rows)} answers written to {QUESTIONS} ({counts['simple']} simple, {counts['rule']} rule)")
