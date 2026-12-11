"""Ask Genie the 40 test questions, grade the answers, and score the rounds.

Run from the repo root:
    python scripts/10_genie_eval.py ask --round 1     # about 15 minutes
    python scripts/10_genie_eval.py score

ask: each question goes to the Genie space in a new conversation, once. For each answer it
saves Genie's SQL, the first rows of its result, its text answer, and an automatic verdict
against the ground truth in genie/questions.csv, to genie/round<N>_answers.csv.

The automatic verdict looks at the first row of Genie's result:
- count: a cell equals the answer exactly; money: a cell is within 1 GBP (sign ignored);
- percent: a cell is within 0.1 point, as a percent or as a fraction;
- number: within 0.1; date: a cell starts with the date;
- label: a cell contains the answer or a listed alternative, letter case ignored.

score: every answer is then read by hand. genie/review.csv holds the hand verdict for each
question and round (correct yes/no, a failure type for each wrong one, a note); where it
disagrees with the automatic verdict, the hand verdict counts. Prints accuracy by question
type and round, applies the H3 rule and the round 2 rule written in the README beforehand,
and writes genie/summary.md.
"""

import argparse
import csv
import json
import sys
import time
from pathlib import Path

from databricks.sdk import WorkspaceClient

SPACE_TITLE = json.loads(Path("genie/space.json").read_text())["title"]
QUESTIONS = Path("genie/questions.csv")
REVIEW = Path("genie/review.csv")
FAILURE_TYPES = ["wrong rule", "wrong table", "wrong filter or date", "misread question", "no answer"]


def as_number(cell):
    """A result cell as a number, or None if it is not one."""
    try:
        return float(str(cell).replace(",", "").replace("£", "").replace("%", ""))
    except (TypeError, ValueError):
        return None


def auto_correct(q, first_row):
    """The automatic verdict: does the first row of Genie's result hold the right answer?"""
    if not first_row:
        return False
    kind, answer = q["answer_kind"], q["answer"]
    numbers = [n for n in map(as_number, first_row) if n is not None]
    if kind == "count":
        return any(n == float(answer) for n in numbers)
    if kind == "money":
        return any(abs(abs(n) - abs(float(answer))) <= 1 for n in numbers)
    if kind == "percent":
        a = float(answer)
        return any(abs(n - a) <= 0.1 or abs(100 * n - a) <= 0.1 for n in numbers)
    if kind == "number":
        return any(abs(n - float(answer)) <= 0.1 for n in numbers)
    if kind == "date":
        return any(str(c).startswith(answer) for c in first_row)
    # label: the answer or a listed alternative, inside any cell
    accepted = [answer.lower()] + [a.lower() for a in q["also_accept"].split("|") if a]
    return any(a in str(c).lower() for c in first_row for a in accepted)


def ask(round_no):
    """Ask all 40 questions once, each in a new conversation, and save the answers."""
    w = WorkspaceClient(profile="online-retail")
    space_id = next(s.space_id for s in w.genie.list_spaces().spaces or [] if s.title == SPACE_TITLE)
    with QUESTIONS.open(newline="") as f:
        questions = list(csv.DictReader(f))

    out = []
    for q in questions:
        rec = {"id": q["id"], "type": q["type"], "question": q["question"], "expected": q["answer"],
               "genie_sql": "", "genie_columns": "", "genie_rows": "", "genie_row_count": "",
               "genie_text": "", "status": ""}
        # A busy service can refuse a request: wait and try again, up to three times
        for attempt in range(3):
            try:
                m = w.genie.start_conversation_and_wait(space_id, q["question"])
                break
            except Exception as e:  # noqa: BLE001 - any API error is retried, then recorded
                rec["status"] = f"error: {e}"[:200]
                time.sleep(30 * (attempt + 1))
        else:
            out.append(rec | {"auto_correct": False})
            print(q["id"], rec["status"])
            continue

        rec["status"] = m.status.value
        for a in m.attachments or []:
            if a.text and a.text.content:
                rec["genie_text"] = a.text.content.strip()
            if a.query:
                rec["genie_sql"] = a.query.query
                # The result rows Genie showed for its query
                r = w.genie.get_message_attachment_query_result(
                    space_id, m.conversation_id, m.message_id, a.attachment_id).statement_response
                rows = (r.result.data_array or []) if r.result else []
                rec["genie_columns"] = json.dumps([c.name for c in r.manifest.schema.columns])
                rec["genie_rows"] = json.dumps(rows[:10])
                rec["genie_row_count"] = r.manifest.total_row_count
        first_row = json.loads(rec["genie_rows"])[0] if rec["genie_rows"] not in ("", "[]") else []
        rec["auto_correct"] = auto_correct(q, first_row)
        out.append(rec)
        print(f"{q['id']}  auto {'right' if rec['auto_correct'] else 'WRONG'}  expected {q['answer']}  first row {first_row}")

    path = Path(f"genie/round{round_no}_answers.csv")
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(out[0].keys()))
        writer.writeheader()
        writer.writerows(out)
    print(f"\n{sum(r['auto_correct'] for r in out)} of {len(out)} right by the automatic check; saved {path}")


def score():
    """Combine automatic and hand verdicts, apply the H3 and round 2 rules, write the summary."""
    review = {}
    with REVIEW.open(newline="") as f:
        for r in csv.DictReader(f):
            assert r["correct"] in ("yes", "no"), r
            assert r["correct"] == "yes" or r["failure_type"] in FAILURE_TYPES, r
            review[(r["round"], r["id"])] = r

    acc, failures, overrides, lines = {}, {}, [], []
    for round_no in ("1", "2"):
        path = Path(f"genie/round{round_no}_answers.csv")
        if not path.exists():
            continue
        with path.open(newline="") as f:
            answers = list(csv.DictReader(f))
        for a in answers:
            hand = review.get((round_no, a["id"]))
            if hand is None:
                sys.exit(f"Round {round_no} {a['id']} has not been read by hand yet (genie/review.csv)")
            right = hand["correct"] == "yes"
            if right != (a["auto_correct"] == "True"):
                overrides.append(f"round {round_no} {a['id']}: automatic {a['auto_correct']}, by hand "
                                 f"{hand['correct']} ({hand['note']})")
            acc.setdefault((round_no, a["type"]), []).append(right)
            if not right:
                failures.setdefault(round_no, {}).setdefault(hand["failure_type"], []).append(a["id"])

    def pct(round_no, qtype):
        v = acc[(round_no, qtype)]
        return 100 * sum(v) / len(v), sum(v), len(v)

    lines.append("# Genie test: results\n")
    lines.append("Written by `scripts/10_genie_eval.py score` from the saved answers and the hand review.\n")
    lines.append("The questions and saved answers (`questions.csv`, `round*_answers.csv`) keep the calendar "
                 "dates Genie was actually asked; the write-ups label years as Y1 (the first full year) "
                 "and Y2 (the final year).\n")
    lines.append("| Question type | " + " | ".join(f"Round {r}" for r in ("1", "2") if (r, "simple") in acc) + " |")
    lines.append("|---|" + "---|" * len([r for r in ("1", "2") if (r, "simple") in acc]))
    for qtype, label in (("simple", "Simple (20)"), ("rule", "Business rule (20)")):
        cells = [f"{pct(r, qtype)[1]} of 20, {pct(r, qtype)[0]:.0f}%" for r in ("1", "2") if (r, qtype) in acc]
        lines.append(f"| {label} | " + " | ".join(cells) + " |")
    totals = []
    for r in ("1", "2"):
        if (r, "simple") in acc:
            right = sum(acc[(r, "simple")]) + sum(acc[(r, "rule")])
            totals.append(f"**{right} of 40, {100 * right / 40:.0f}%**")
    lines.append("| **All 40** | " + " | ".join(totals) + " |\n")

    # H3, by the rule committed before round 1
    s1, r1 = pct("1", "simple")[0], pct("1", "rule")[0]
    gap = s1 - r1
    h3 = "holds" if gap >= 20 else ("is rejected" if r1 >= s1 else "holds only in part")
    lines.append(f"**H3 {h3}:** in round 1 simple questions scored {s1:.0f}% and rule questions "
                 f"{r1:.0f}%, a gap of {gap:.0f} points (the bar was 20).\n")
    if ("2", "rule") in acc:
        s2, r2 = pct("2", "simple")[0], pct("2", "rule")[0]
        worth = (r2 - r1 >= 20) and (s1 - s2 <= 5)
        lines.append(f"**Round 2 {'is' if worth else 'is not'} worth it** by the rule written beforehand: "
                     f"rule questions went from {r1:.0f}% to {r2:.0f}% ({r2 - r1:+.0f} points; the bar was +20), "
                     f"simple questions from {s1:.0f}% to {s2:.0f}%.\n")

    lines.append("**Wrong answers by failure type:**\n")
    for round_no, by_type in sorted(failures.items()):
        lines.append(f"- Round {round_no}: " + "; ".join(
            f"{t} {len(ids)} ({', '.join(ids)})" for t, ids in sorted(by_type.items(), key=lambda x: -len(x[1]))))
    if overrides:
        lines.append("\n**Where the hand review changed the automatic verdict:**\n")
        lines += [f"- {o}" for o in overrides]

    text = "\n".join(lines) + "\n"
    Path("genie/summary.md").write_text(text)
    print(text)


parser = argparse.ArgumentParser()
sub = parser.add_subparsers(dest="cmd", required=True)
p_ask = sub.add_parser("ask")
p_ask.add_argument("--round", type=int, choices=[1, 2], required=True)
sub.add_parser("score")
args = parser.parse_args()
if args.cmd == "ask":
    ask(args.round)
else:
    score()
