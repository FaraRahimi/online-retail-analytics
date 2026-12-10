# Online Retail Analytics: customer lifecycle and revenue drivers

**Status: in progress.** Phase 0 (define and set up) is under way. The answer, findings and
recommendations will go at the top of this page when the analysis is done.

An end-to-end analytics project on about 1 million real order lines from a UK online
retailer: from a MySQL source database, through a Databricks lakehouse (PySpark, Delta
tables), to a customer lifecycle analysis, a model of what drives daily revenue, a dashboard
and a natural-language assistant the business can query, tested for accuracy.

## The brief

- **Stakeholder:** the Head of E-commerce at a UK online giftware retailer. Her team runs the
  email campaigns and decides which customers get which offer. The company and the request
  are fictional; the data is real.
- **Decision:** where to spend next year's retention budget, and when to time campaigns.
- **What they can change:**
  - which customer groups get retention offers, and which get none;
  - when campaigns go out (week, season, around bank holidays);
  - which routine data questions the team answers themselves instead of asking an analyst.
- **What they already believe (to confirm or challenge):**
  - the best customers stay loyal on their own, so retention money should go to new
    customers;
  - sales depend mostly on the weather.

**Business context.** An online shop knows every order, but not why a customer stops
ordering. Customers rarely announce that they are leaving: they order less often, then stop.
Seeing that drift early, by tracking which value group each customer is in over time, is
what makes a retention offer arrive before the customer is gone. Revenue also moves for
reasons the shop does not control, such as season, weekday, weather and bank holidays.
Separating those from the effect of the shop's own actions is what makes a campaign result
believable.

## Business questions

1. **Customer lifecycle.** Which customers are worth protecting, which are slipping, and how
   do customers move between value groups from one quarter to the next?
2. **Revenue drivers.** How much of daily revenue moves with things the shop does not
   control: weather, bank holidays, weekday and season?
3. **Self-service.** Can the marketing team answer routine data questions themselves with a
   natural-language assistant, and how far can they trust the answers?

**Hypotheses (written before any analysis):**

- **H1 (lifecycle).** Most customers who leave the top group drop one group first rather than
  disappearing at once, so there is an early-warning group worth targeting.
- **H2 (drivers).** For an online giftware shop, season and weekday move daily revenue far
  more than weather does. This challenges the team's second belief.
- **H3 (self-service).** The assistant answers simple totals well, but fails more often on
  questions that need a business rule (net revenue, cancellations, active customers).

**Out of scope:** profit (no cost data), marketing campaign results (no campaign data exists
in this dataset), web traffic and conversion (no website data), individual product pricing.

## Metric definitions

**Ground rules for every KPI:**

- **Currency is pounds sterling (GBP),** as in the source data.
- **Only product lines are revenue.** Postage, manual entries, bank charges, marketplace
  fees, adjustments, gift vouchers and bad-debt write-offs are not product sales.
- **Cancellations count against revenue.** A cancelled line takes its value back off.
- **Customer KPIs use only rows with a customer ID.** About 23% of rows have none. They count
  for revenue, but cannot be placed in a customer group.

| KPI | What it measures | Formula | Unit |
|---|---|---|---|
| 1. Net revenue | what the shop actually sold | quantity × price on product lines, minus cancelled lines | GBP |
| 2. Repeat purchase rate | how many customers come back | customers with 2+ invoices / all customers, in the window | % |
| 3. Segment retention | whether a group keeps its customers | customers in the same or a higher group one snapshot later / customers in the group | % |
| 4. Driver effect | how much one outside factor moves revenue | change in daily net revenue linked to one factor, the others held fixed | GBP and % |
| 5. Assistant accuracy | how far the team can trust the assistant | questions answered correctly / 40 test questions | % |

## Key decisions

**1. Customer groups use fixed RFM rules.** RFM means Recency (days since the last order),
Frequency (number of orders) and Monetary value (total spend). The thresholds are written once
and used at every snapshot, so a customer only changes group when their own behaviour
changes. Rejected: scoring customers 1 to 5 against everyone else each quarter (the cut-offs
move every quarter, so a customer can change group without doing anything differently) and
k-means clustering (the clusters are recalculated each run and mean different things each
time, so movement between them cannot be tracked).

**2. Each snapshot looks back 12 months, taken at each quarter end.** Snapshots on
31 Dec 2010, 31 Mar 2011, 30 Jun 2011 and 30 Sep 2011: four snapshots, three movements. Each
one covers a full year, so the Christmas peak is inside every snapshot instead of filling one
quarter and emptying the next. Rejected: calendar quarters, where the post-Christmas drop
would look like customers leaving when it is only the season.

**3. Wholesale buyers stay in, flagged, and the main result is shown with and without them.**
The data source says many customers are wholesalers, but no field marks them, so removing
them would rest on a guessed cut-off. Flagging large-order customers and running the result
both ways shows whether the conclusion depends on them.

## Scope and data plan

- **Period:** all order lines from 2009-12-01 to 2011-12-09.
- **Level of detail:** one row per product per invoice in the source; one row per customer
  per snapshot for the lifecycle analysis; one row per day for the revenue drivers.
- **Weather:** daily maximum temperature, rain and sunshine for London. 92% of order lines
  come from UK customers and the shop is UK-based, so London weather is a stand-in for the
  customers' weather, not a measure of it.
- **Bank holidays:** England and Wales.
- **Known data issues, handled by written rules in the cleaning step:** the two source sheets
  overlap on 1 to 9 December 2010; exact duplicate rows; missing customer IDs; cancellations;
  non-product stock codes; bad-debt adjustments; zero and negative prices; partial first and
  last quarters.

## Architecture (planned)

1. **Source system:** the raw order lines in MySQL, as the shop's operational database.
2. **Lakehouse:** Databricks, in three Delta layers built with PySpark:
   - **bronze**, the export as received, plus a load timestamp;
   - **silver**, cleaned, with every rule above applied;
   - **gold**, business-ready tables.
3. **Reconciliation:** daily row counts and revenue compared between MySQL and Databricks,
   with expected numbers written before running and every difference logged with its cause.
4. **Reporting model:** a star schema with one order-line fact table and dimension tables for
   customer, product, date (with weather and holiday columns) and country.
5. **Delivery:** a Databricks dashboard, a Genie space (natural-language questions over the
   gold tables) evaluated on 40 hand-checked questions, and a one-page memo for the
   stakeholder.

## Expected numbers (written before running any code)

Each number is worked out from the dataset profile before the conversion script runs, so the
script's output is a test, not just a result.

- **CSV row count after removing the sheet overlap: 1,044,848.**
  Sheet `Year 2009-2010` has 525,461 rows and sheet `Year 2010-2011` has 541,910. The week of
  1 to 9 December 2010 is in both sheets (22,523 rows). Sheet 1 keeps it, and sheet 2 is used
  only from 2010-12-10: 525,461 + 541,910 - 22,523 = 1,044,848.
- **Exact duplicate rows do not change this number.** Only the sheet overlap is removed at this
  stage; duplicates are a real source problem and stay in the source database, to be handled
  by a written rule in the cleaning step.

## Data source

- **Order data:** Chen, D. (2012). *Online Retail II* [Dataset]. UCI Machine Learning
  Repository. [https://doi.org/10.24432/C5CG6D](https://doi.org/10.24432/C5CG6D). Licence
  CC BY 4.0. Download the zip from the
  [dataset page](https://archive.ics.uci.edu/dataset/502/online+retail+ii) and unzip it into
  `data/raw/` (the file is not in this repo).
- **Weather:** [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api),
  free, no key needed.
- **Bank holidays:** the [`holidays`](https://pypi.org/project/holidays/) Python package,
  England.

## Project structure

```
data/raw/        the downloaded dataset (gitignored)
sql/mysql/       MySQL schema, load and checks
databricks/      Databricks notebooks, numbered in run order
genie/           the 40 test questions and their checked answers
docs/            schema diagram, charts and the stakeholder memo
```
