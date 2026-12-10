"""Create the Genie space for round 1, or add the written business rules for round 2.

Run from the repo root:
    python scripts/09_genie_space.py --round 1
    python scripts/09_genie_space.py --round 2

What it does:
- Round 1: creates the space from genie/space.json: the 11 business tables, a title and a
  description, nothing else. Genie then knows only the table and column descriptions, which is
  what a team has on day one. An older space with the same title is moved to the trash first,
  so a rerun starts clean.
- Round 2: adds genie/instructions.json to the same space: the business rules as text, plus
  five example queries that use other dates than the 40 test questions.

Prints the space's link. Uses the "online-retail" profile in ~/.databrickscfg.
"""

import argparse
import json
import os
import uuid
from pathlib import Path

from databricks.sdk import WorkspaceClient


parser = argparse.ArgumentParser()
parser.add_argument("--round", type=int, choices=[1, 2], required=True)
args = parser.parse_args()

w = WorkspaceClient(profile="online-retail")
# The workspace's SQL warehouse: DATABRICKS_WAREHOUSE_ID if set, else the first one (Free Edition has one)
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID") or next(iter(w.warehouses.list())).id
space = json.loads(Path("genie/space.json").read_text())


def new_id():
    """Genie wants a 32-character id on every instruction and example."""
    return uuid.uuid4().hex


def find_space():
    """Return the id of the space with our title, or None."""
    for s in w.genie.list_spaces().spaces or []:
        if s.title == space["title"]:
            return s.space_id
    return None


# The part both rounds share: the tables, sorted as the API expects
serialized = {
    "version": 2,
    "data_sources": {"tables": [{"identifier": t} for t in sorted(space["tables"])]},
}

if args.round == 1:
    # Start clean: trash an earlier space with the same title
    old = find_space()
    if old:
        w.genie.trash_space(old)
        print(f"Moved the earlier space {old} to the trash")
    created = w.genie.create_space(
        warehouse_id=WAREHOUSE_ID, serialized_space=json.dumps(serialized),
        title=space["title"], description=space["description"])
    space_id = created.space_id
else:
    # Round 2: the same space, now with the business rules and example queries
    space_id = find_space()
    if not space_id:
        raise SystemExit("No round 1 space found: run --round 1 first")
    rules = json.loads(Path("genie/instructions.json").read_text())
    serialized["instructions"] = {
        "text_instructions": [{
            "id": new_id(),
            "content": [f"* {line}\n" for line in rules["text_instructions"]],
        }],
        "example_question_sqls": sorted([{
            "id": new_id(),
            "question": [ex["question"]],
            "sql": [ex["sql"]],
        } for ex in rules["example_question_sqls"]], key=lambda e: e["id"]),
    }
    w.genie.update_space(space_id, serialized_space=json.dumps(serialized))

# Read the space back to confirm what Genie now sees
got = json.loads(w.genie.get_space(space_id, include_serialized_space=True).serialized_space)
tables = len(got["data_sources"]["tables"])
rules_count = len(got.get("instructions", {}).get("text_instructions", [{}])[0].get("content", [])) \
    if got.get("instructions", {}).get("text_instructions") else 0
examples = len(got.get("instructions", {}).get("example_question_sqls", []))
print(f"Round {args.round} space {space_id}: {tables} tables, {rules_count} rule lines, {examples} example queries")
print(f"{w.config.host}/genie/rooms/{space_id}")
