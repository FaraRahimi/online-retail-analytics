# Memo: where to spend the retention budget, when to time campaigns, and what the team can ask the data itself

**To:** Head of E-commerce · **From:** Data analyst · **Data:** 1,021,268 product order lines
over 24 months of trading (two Christmas seasons), checked line by line against the source
database (0 unexplained differences). Source, and how years are labelled (Y1, Y2): the README's Data source section.

## The answer in three lines

1. **Your best customers do not stay loyal on their own, and your biggest leak is the Loyal
   group.** One Champion in four leaves the top group within six months, and half of Loyal
   customers drop a group every quarter.
2. **Sales follow the calendar, not the weather.** November brings 2.6 times a February day and
   Sunday less than half a Thursday; weather adds almost nothing to a forecast.
3. **Your team can answer routine questions with Genie, once the business rules are written
   in.** Out of the box it gets one rule question in three wrong, and the wrong answers sound
   as sure as the right ones.

## 1. Customers: protect Champions, fix Loyal, follow up Christmas newcomers

- **Champions are 14% of customers and bring 63% of 12-month spend** (734 customers, £5.0M, in
  the 12 months to the latest snapshot, end of September). Of those in the top group six months
  earlier, 74% were still there in September:
  the belief that they stay on their own holds only in part.
- **A Champion's first step down is an early warning.** Of 138 who dropped one group, 58 fell
  further by the next quarter and only 42 came back.
- **Loyal is where the money leaks.** Half of Loyal customers drop each quarter and only 13% to
  16% move up; in two quarters 894 of them moved down, holding £1.25M of 12-month spend, more
  than any other group.
- **Christmas newcomers rarely return:** 20% became repeat customers, against 40% to 43% of
  newcomers in spring and summer.

**Recommendation:** spend retention money on (a) the about 140 Champions who drop a group each
quarter, at their first step down, (b) a "next order" programme for Loyal customers, and
(c) a January follow-up for Christmas newcomers, not on new customers in general. Keep a
random holdout group out of every campaign: this data has no campaigns, so only a holdout
can show what contact changes.

## 2. Timing: plan by the calendar

- Tested on months it had not seen, a calendar model (month, weekday, bank holidays) cut the
  forecast error from 47.7% to 32.6%; adding weather cut it by 0.26 points more.
- **November +163% against February, October +101%, September +67%.** Sunday is 55% below
  Thursday. The days before and after a bank holiday run about 25% below normal.
- Rain is the only weather signal: about +10% on a wet day, and not robust.

**Recommendation:** start the Christmas push in September and put the budget into September to
November; compare daily results on the same weekday; treat days around bank holidays as short
days; do not build weather-triggered campaigns.

## 3. Self-service: what the team can ask the data itself

- **Tested on 40 questions whose answers were worked out in SQL first.** With table descriptions
  only, Genie got 19 of 20 simple questions right (totals, counts, top lists) but only 13 of 20
  that need a business rule.
- **Every rule failure came from three rules:** a cancellation is not an order (5,875 customers
  instead of 5,852; average order £422 instead of £506), the shop is closed on some days
  (£26,278 a day instead of £31,625), and two customer populations in one table.
- **Twelve lines of written rules and five example queries fixed all 20 rule questions,** but
  two simple questions then went wrong because a rule was applied where it did not belong.
- **The dashboard** (revenue, customer groups, revenue drivers) covers the questions you already
  ask every week; its headline numbers are checked against the analysis.

**Recommendation:** use the dashboard for the weekly numbers and Genie for new questions, with
the rules written in; ask the team to open the SQL for anything about customers, orders or
daily averages; and rerun the 40 test questions whenever the instructions change.

## What this cannot tell you

There is no cost data (so no profit), no campaign data (so no proof that contact works), and no
website data. Guest orders (13.6% of revenue) cannot be followed over time. London weather
stands in for the whole UK.

*Details, code and every check: the project README. Dashboard: three pages (revenue, customer
groups, revenue drivers) in Databricks.*
