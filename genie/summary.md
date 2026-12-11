# Genie test: results

Written by `scripts/10_genie_eval.py score` from the saved answers and the hand review.

The questions and saved answers (`questions.csv`, `round*_answers.csv`) keep the calendar dates Genie was actually asked; the write-ups label years as Y1 (the first full year) and Y2 (the final year).

| Question type | Round 1 | Round 2 |
|---|---|---|
| Simple (20) | 19 of 20, 95% | 18 of 20, 90% |
| Business rule (20) | 13 of 20, 65% | 20 of 20, 100% |
| **All 40** | **32 of 40, 80%** | **38 of 40, 95%** |

**H3 holds:** in round 1 simple questions scored 95% and rule questions 65%, a gap of 30 points (the bar was 20).

**Round 2 is worth it** by the rule written beforehand: rule questions went from 65% to 100% (+35 points; the bar was +20), simple questions from 95% to 90%.

**Wrong answers by failure type:**

- Round 1: wrong rule 7 (R04, R05, R06, R07, R10, R14, R19); wrong filter or date 1 (S03)
- Round 2: wrong rule 2 (S02, S18)

**Where the hand review changed the automatic verdict:**

- round 1 S04: automatic False, by hand yes (right (November, Y2), shown as year and month in two columns, which the automatic check cannot read)
- round 1 R03: automatic False, by hand yes (-2.43%: right size, negative sign explained in the text; judged by the same sign allowance as R02 (counted wrong, H3 would still hold))
