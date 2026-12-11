# Online Retail Analytics: customer lifecycle and revenue drivers

An end-to-end analytics project on about 1 million real order lines from a UK online
retailer: from a MySQL source database, through a Databricks lakehouse (PySpark, Delta
tables), to a customer lifecycle analysis, a model of what drives daily revenue, a dashboard
and a natural-language assistant the business can query, tested for accuracy.

## The answer

For the Head of E-commerce of a UK online giftware shop, from 1,021,268 real product order lines
over 24 months of trading (two Christmas seasons; source and date labels under
[Data source](#data-source)), checked day by day from the source database to the reporting
tables with 0 unexplained differences. The one-page version is [the memo](docs/memo.md).

1. **Customers: the best customers do not stay loyal on their own, and the biggest leak is the
   Loyal group.** Champions are 14% of customers and bring 63% of 12-month spend, but one in four
   leaves the top group within six months, and a Champion's first step down is a warning: more
   fall further (58) than come back (42). Half of Loyal customers drop a group every quarter,
   with £1.25M of spend moving down in two quarters. Christmas newcomers return half as often as
   other newcomers (20% against 40% to 43%).
   **Recommendation:** spend retention money on Champions at their first step down, a "next
   order" programme for Loyal customers and a January follow-up for Christmas newcomers, each
   with a random holdout group so its effect can be measured.
   [Details](#customer-lifecycle)
2. **Revenue drivers: sales follow the calendar, not the weather.** Tested on months it never
   saw, a calendar model cut the forecast error from 47.7% to 32.6%; weather cut it by 0.26 points
   more. A November day brings 2.6 times a February day, Sunday 55% less than Thursday, and the
   days around bank holidays about 25% less. Rain may add about 10%, not robustly.
   **Recommendation:** start the Christmas push in September, compare results on the same
   weekday, and do not build weather-triggered campaigns.
   [Details](#revenue-drivers)
3. **Self-service: the team can answer routine questions with Genie once the business rules are
   written in.** On 40 questions checked in SQL beforehand, Genie got 95% of simple questions
   right but only 65% of questions that need a business rule (cancellations, closed days,
   customer populations); twelve lines of written rules raised those to 100%, while two simple
   questions slipped. A [three-page dashboard](#self-service-dashboard-and-genie) covers the
   questions the team already knows it will ask.
   **Recommendation:** write the rules in before handing Genie over, read the SQL for anything
   about customers or averages, and rerun the 40 test questions after every change.
   [Details](#self-service-dashboard-and-genie)

**What was built:** a MySQL source database, a Databricks lakehouse (bronze, silver, gold, in
PySpark and Delta tables), a day-by-day reconciliation across every layer with a self-test, a
star schema with declared keys, a customer lifecycle analysis at four snapshots, a regression
of daily revenue tested month by month, a dashboard and a Genie space with a 40-question
evaluation. Every expected result was written down and committed before the code that tested it.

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
  disappearing at once, so there is an early-warning group worth targeting. *(Restated before
  any result, because with quarterly snapshots it could not fail; see Customer lifecycle.)*
- **H2 (drivers).** For an online giftware shop, season and weekday move daily revenue far
  more than weather does. This challenges the team's second belief. *(Held: see Revenue
  drivers.)*
- **H3 (self-service).** The assistant answers simple totals well, but fails more often on
  questions that need a business rule (net revenue, cancellations, active customers).
  *(Test fixed before Genie was asked. Held: see Self-service.)*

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
31 Dec Y1, 31 Mar Y2, 30 Jun Y2 and 30 Sep Y2: four snapshots, three movements. Each
one covers a full year, so the Christmas peak is inside every snapshot instead of filling one
quarter and emptying the next. Rejected: calendar quarters, where the post-Christmas drop
would look like customers leaving when it is only the season.

**3. Wholesale buyers stay in, flagged, and the main result is shown with and without them.**
The data source says many customers are wholesalers, but no field marks them, so removing
them would rest on a guessed cut-off. Flagging large-order customers and running the result
both ways shows whether the conclusion depends on them.

## Scope and data plan

- **Period:** all order lines from 1 December Y0 to 9 December Y2 (25 months; years are labelled
  Y0, Y1 and Y2, see [Data source](#data-source)).
- **Level of detail:** one row per product per invoice in the source; one row per customer
  per snapshot for the lifecycle analysis; one row per day for the revenue drivers.
- **Weather:** daily maximum temperature, rain and sunshine for London. 92% of order lines
  come from UK customers and the shop is UK-based, so London weather is a stand-in for the
  customers' weather, not a measure of it.
- **Bank holidays:** England.
- **Known data issues, handled by written rules in the cleaning step:** the two source sheets
  overlap on 1 to 9 December Y1; exact duplicate rows; missing customer IDs; cancellations;
  non-product stock codes; bad-debt adjustments; zero and negative prices; partial first and
  last quarters.

## Architecture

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
  The first sheet has 525,461 rows and the second has 541,910. The week of
  1 to 9 December Y1 is in both sheets (22,523 rows). Sheet 1 keeps it, and sheet 2 is used
  only from 10 December Y1: 525,461 + 541,910 - 22,523 = 1,044,848.
- **Exact duplicate rows do not change this number.** Only the sheet overlap is removed at this
  stage; duplicates are a real source problem and stay in the source database, to be handled
  by a written rule in the cleaning step.

## Source database (MySQL)

The shop's operational database, as the starting point of the pipeline: one table,
`raw_order_lines`, holding every order line as received. Nothing is cleaned here except the
overlap between the two source sheets (key decision P1 below). Duplicates, cancellations,
missing customer IDs and the other data problems are real source problems, so they stay in
and are handled by written rules in the lakehouse.

**Table `raw_order_lines`:** the eight source columns with plain names (`invoice`,
`stock_code`, `description`, `quantity`, `invoice_date`, `price`, `customer_id`, `country`)
plus `line_id`, a row number MySQL assigns in load order. The data has exact duplicate rows,
so no combination of the source columns identifies a row; `line_id` does, which lets one row be
traced from MySQL into Databricks. Every column has a comment with its source name and range.

Type choices that matter:

- `price` is `DECIMAL(10,3)`: an exact number with 3 decimals, because prices of 0.001 exist
  and 2 decimals would silently round them to 0.00.
- `customer_id` and `description` are the only columns allowed to be empty, and empty means
  `NULL`. A missing customer loaded as 0 would count as one very large customer.
- Text is `utf8mb4`, so the pound sign in gift voucher descriptions is stored correctly.

**Load decisions:**

- **P1. The sheet overlap is removed while converting to CSV.** 1 to 9 December Y1 is in both
  yearly sheets; sheet 2 is used only from 10 December Y1. The overlap comes from how the source
  file was split into two sheets, not from the shop's database, which holds each order once.
- **P2. `line_id` as the row identity**, for the reason above.
- **Backslashes are ordinary text** (`ESCAPED BY ''`): 12 descriptions contain one, and MySQL's
  default would read it as an escape character and change the text.
- **Warnings are counted after the load.** Loading a local file makes MySQL turn bad values into
  warnings instead of stopping, so a problem would load silently. The load must show 0.

**Validation:** `sql/mysql/03_checks.sql` runs 19 checks, each with its expected number worked
out in Python first, so two separate tools have to agree. All 19 pass, including:

| Check | Result |
|---|---|
| Rows loaded | 1,044,848 |
| Total quantity x price | 18,909,762.118 GBP, equal to the Python checksum |
| Missing customer IDs | 235,287, all `NULL`, none 0 |
| Date range | 1 Dec Y0 07:45 to 9 Dec Y2 12:50 |
| Cancellation lines, bad-debt lines, exact duplicates | 19,165, 6 and 11,812, all still in |

**Known difference for the reconciliation:** MySQL counts 5,132 distinct stock codes, Python
5,305. MySQL's default text comparison ignores letter case, so `85123A` (5,711 rows) and
`85123a` (99 rows) count as one code; Python and Spark count them as two. Both numbers are
checked on purpose, and the difference goes into the reconciliation issue log.

## Lakehouse (Databricks)

The order lines travel from MySQL to Databricks as a file, then through three Delta layers.
Databricks Free Edition cannot reach a database on a laptop, so the hand-over is a Parquet
extract; in a company the same step is a scheduled connector.

```
MySQL raw_order_lines
  -> scripts/02_extract_from_mysql.py   Parquet extract, fixed column types
  -> scripts/03_upload_to_databricks.py volume /Volumes/workspace/online_retail/landing
  -> databricks/01_bronze.py            bronze_order_lines        as received, + lineage
  -> databricks/02_silver.py            silver_order_lines        cleaned with rules S1 to S10
                                        silver_rejected_lines     removed rows, with the rule
  -> databricks/03_gold_daily.py        gold_daily_revenue        one row per day, + weather, holidays
     (scripts/05_fetch_reference_data.py lands the weather and holiday files it joins)
```

Everything runs from the laptop through the Databricks Python SDK: no notebook is edited in the
browser. `scripts/04_run_notebook.py <name>` copies a notebook from `databricks/` into the
workspace and runs it on serverless compute, so the files in this repo are the master copy.
Every notebook ends with checks and stops the run if one fails.

### The tables

| Table | Grain | Rows | What it is for |
|---|---|---|---|
| `bronze_order_lines` | one order line | 1,044,848 | the extract exactly as received, plus `_ingested_at` and `_source_file` |
| `silver_order_lines` | one order line | 1,027,004 | cleaned and labelled; the base for everything after |
| `silver_rejected_lines` | one order line | 17,844 | removed rows, unchanged, with `reject_reason` |
| `gold_daily_revenue` | one calendar day | 739 | daily net revenue with London weather and England bank holidays |
| `ref_weather_london_daily` | one day | 739 | Open-Meteo daily weather, central London |
| `ref_bank_holidays_england` | one holiday | 21 | England bank holidays in the period |

Every table and every silver and gold column has a description in the catalog, which is also
what the Genie assistant reads later.

### Cleaning rules (bronze to silver)

Written down before the silver code, each one based on a profile of the bronze table. A row is
removed by the first rule it matches, and removed rows are kept in `silver_rejected_lines`, so
any rule can be checked or undone.

| Rule | Issue found | Action | Rows | Revenue |
|---|---|---|---|---|
| S1 | exact duplicate rows (all 8 source columns equal) | keep the first copy, remove the others | 11,812 | £54,228.42 |
| S2 | price 0: stock corrections ("damaged", "lost"), all 4,275 missing descriptions | remove | 6,014 | £0 |
| S3 | test products `TEST001`, `TEST002` | remove | 14 | £203.50 |
| S4 | two giant orders (80,995 and 74,215 units) cancelled 12 and 16 minutes later | remove sale and cancellation | 4 | £0 |
| S5 | 173 stock codes in two letter cases (`85123A`, `85123a`), same product | upper-case, trim | | |
| S6 | descriptions with outer or repeated spaces | trim, collapse | | |
| S7 | postage, fees, adjustments, discounts, samples, vouchers | label `line_type`; only `product` is revenue | | |
| S8 | cancellations (invoice starts with `C`) | keep as negative revenue, flag | | |
| S9 | no customer ID | keep for revenue, flag `has_customer` | | |
| S10 | revenue is not a column | `quantity * price`, exact decimal | | |

**The one rule that cannot be proven:** S1. The shop does put the same product on one invoice
twice (10,894 times with different quantities), so some exact repeats may be real. Removing
them is the conservative choice; the £54,228 (0.29% of the total) is the size of the doubt.

**Checks, all passing:** bronze rows = silver rows + removed rows, with no row in both; the
bronze money total = silver total + removed total, to the penny; S1 removes the same 11,812
copies MySQL counted; no zero price, missing description or lower-case stock code is left.

### Revenue after cleaning

| `line_type` | Lines | Revenue (GBP) |
|---|---|---|
| product | 1,021,268 | 18,927,399.07 |
| postage | 3,771 | 433,410.51 |
| voucher | 78 | 1,686.61 |
| sample | 101 | -5,991.11 |
| discount | 173 | -12,879.63 |
| adjustment | 1,461 | -223,359.07 |
| fee | 152 | -264,936.18 |

**Net revenue (KPI 1): £18,927,399.07** = gross product sales £19,398,208.44 + product
cancellations -£470,809.37, over 604 trading days.

### Found while building, used later

- **The shop never trades on a bank holiday** (0 of 21) and closes from 24 to 31 December.
  With Saturdays (1 traded in two years), these are closed days, not bad days. So the revenue
  model can only look at bank holidays through the days around them.
- **Stock code counts differ between the systems on purpose:** 5,305 in bronze, 5,132 in
  MySQL (it ignores letter case), 5,131 after rule S5 (MySQL also keeps `47503J` with a
  trailing space apart). Both go in the reconciliation issue log.

## Reconciliation

Does the copy match the source, and did each step after it change only what it was meant to?
The same numbers are computed in two places and compared **per day**, because a total that
matches can still hide two days that are wrong in opposite directions. Every difference goes in
an issue log with its cause. Done when no difference is unexplained.

**Decisions:**

- **The whole chain, every hop per day,** so a difference points to the step that caused it.
- **One query, two engines:** a Python script sends the same SQL text to MySQL and to the
  Databricks SQL warehouse and compares the answers. A difference then comes from the data or
  the engine, never from two different queries.
- **Exact, no tolerance.** Both sides hold prices as exact decimals, so even £0.001 is a
  finding. A tolerance would hide the float problem this pipeline was built to avoid.
- **Single rows too, by key:** every `line_id` must exist exactly once on each side.

**Expected, per hop (written and committed before the reconciliation code existed):**

| Hop | Compared | Grain | Metrics | Expected |
|---|---|---|---|---|
| 1. The copy | MySQL `raw_order_lines` vs `bronze_order_lines` | 604 days | order lines, revenue, units, invoices, cancellation lines, lines without customer, distinct stock codes | the first 6 match on every day; stock codes differ (issue I-1) |
| 2. The cleaning | `bronze_order_lines` vs `silver_order_lines` + `silver_rejected_lines` | 604 days | order lines, revenue, units, cancellation lines, lines without customer | all match on every day |
| 3. The summary | `silver_order_lines` (product lines) vs `gold_daily_revenue` | 739 days | net revenue, gross sales, cancellations, units sold, product lines, invoices | all match on every day; a day without orders is 0 on both sides |

Invoices and distinct stock codes cannot be added up across tables, so hop 2 uses only the
metrics that can.

**Expected, by key (single rows):** MySQL and bronze each hold 1,044,848 `line_id` values, all
distinct, from 1 to 1,044,848, summing to 545,854,193,976 (n × (n + 1) / 2). Silver and
rejected share no `line_id`, and together give the same five numbers.

**Expected differences, known before running:**

- **I-1. Distinct stock codes, hop 1.** MySQL's text comparison (`utf8mb4_0900_ai_ci`)
  ignores letter case, so `85123A` and `85123a` sold on the same day count as one code in MySQL
  and two in Databricks. Expected: bronze is never lower than MySQL, and on every day the gap
  equals the number of codes sold that day in two spellings. The script tests this per day, so
  "explained" is a check, not a label.

**Expected number of unexplained differences: 0.**

### Result: as expected, 0 unexplained

| Hop | Days | Comparisons | Match | Explained | Unexplained |
|---|---|---|---|---|---|
| 1. MySQL vs bronze | 604 | 4,228 | 4,047 | 181 | 0 |
| 2. bronze vs silver + rejected | 604 | 3,020 | 3,020 | 0 | 0 |
| 3. silver vs gold | 739 | 4,434 | 4,434 | 0 | 0 |
| 4. silver product lines vs fact (added with the star schema) | 604 | 4,228 | 4,228 | 0 | 0 |

- **The copy is exact.** On every one of 604 days, order lines, revenue (to the 3rd decimal),
  units, invoices, cancellation lines and lines without a customer are identical in MySQL and
  Databricks. The only differences are the 181 days with a stock code sold in both letter cases,
  and on each of them the gap equals the number of such codes (issue I-1).
- **The cleaning removed exactly what the rules say,** day by day, and nothing else.
- **The daily summary adds up to the order lines** on all 739 calendar days.
- **The star schema's fact table equals silver's product lines** on every day and metric.
- **Keys:** every `line_id` from 1 to 1,044,848 exists exactly once in MySQL, in bronze, and in
  silver + rejected together.
- **The check itself was tested:** `--self-test` plants a deleted row and a price changed by
  £0.001; both are caught on the right days, to the third decimal.

Every difference, including two fixed earlier in the pipeline, is in
[`docs/reconciliation/issue_log.md`](docs/reconciliation/issue_log.md); the summary and the
full day-by-metric table are in the same folder.

## Reporting model (star schema)

Silver is built to be correct; the star schema is built to be asked questions. One fact table of
order lines in the middle, four dimension tables around it, each joined by one key, so the
obvious query gives the right answer for a person, a dashboard or Genie.

**Decisions:**

- **Grain: one fact row per order line** (one product on one invoice), the finest the data has,
  so any other view can be added up from it.
- **Product lines only** (sales and cancellations) in the fact table. Every KPI uses product
  lines only, so `SUM(revenue)` is right by default; postage, fees and adjustments stay in
  silver. Kept in, forgetting one filter would add £433,411 of postage to "revenue".
- **An unknown member for missing customers:** customer `-1`, "Guest or unknown". With an empty
  key, any report joining to customers would silently lose 227,089 lines and £2,568,806 (13.6%
  of revenue).
- **One row per product and per customer, with the most frequent value** where it changed over
  time (596 products renamed, 13 customers seen with two countries); a tie goes to the most
  recent value. The fact table still holds each line's own country. Rejected: the latest value
  (a name used for one week can replace one used for two years) and keeping the full history
  (no business question needs old product names).

**Expected (written and committed before the star-schema code existed):**

| Table | Grain | Key | Expected rows |
|---|---|---|---|
| `fact_order_lines` | one product order line | `line_id` | 1,021,268, total revenue £18,927,399.067 |
| `dim_customer` | one customer | `customer_id` | 5,876 (5,875 customers + the unknown member) |
| `dim_product` | one stock code | `stock_code` | 4,738 |
| `dim_date` | one calendar day | `date` | 739 |
| `dim_country` | one country | `country` | 43 |

And for every table: 0 duplicate keys. For the fact table: 0 orphans (every key found in its
dimension), 0 empty keys, and per day the same lines and revenue as silver's product lines.

### Result: as expected

Built by `databricks/04_star_schema.py`; diagram and query rules in
[`docs/star_schema.md`](docs/star_schema.md).

- **Every table has exactly the rows written down beforehand,** and every key is unique.
- **0 orphans:** every fact row finds its day, customer, product and country.
- **The money survives every join:** the fact joined to all four dimensions still totals
  £18,927,399.067, the same as silver's product lines. The 227,089 guest lines (£2,568,806)
  stay in, through customer `-1`.
- **Per day, the fact equals silver's product lines** on all 7 metrics (reconciliation hop 4:
  4,228 of 4,228 comparisons match, with customer `-1` turned back into "no customer").
- **Keys are declared in Unity Catalog:** 5 primary keys and 4 foreign keys. Databricks does not
  enforce them, which is why the checks above exist; the catalog and Genie use them to join.
- **One count moved, explained:** 12 customers ordered from two countries in the fact, not the
  13 seen in silver. Customer 12745's second country (EIRE) is on one manual adjustment line
  only, and adjustments are not in the fact (decision M2).

## Customer lifecycle

**Question:** which customers are worth protecting, which are slipping, and how do customers
move between groups from one quarter to the next? It tests the team's belief that "the best
customers stay loyal on their own", and hypothesis H1.

**Decisions:**

- **Snapshots** (D2): 31 Dec Y1, 31 Mar Y2, 30 Jun Y2 and 30 Sep Y2, each looking back 12
  months, so every snapshot holds one full Christmas.
- **Seven groups from recency and frequency, with fixed rules** (D1, C1). Recency: recent (90 days
  or less since the last order), cooling (91 to 180), quiet (181 to 365). Frequency: orders
  (invoices) in the 12 months.

  | Rank | Group | Rule |
  |---|---|---|
  | 1 | Champions | recent, 6+ orders |
  | 2 | Loyal | recent with 2 to 5 orders, or cooling with 6+ |
  | 3 | New | first order ever in the last 90 days |
  | 3 | Occasional | the rest of recent and cooling |
  | 4 | At risk | quiet, 2+ orders |
  | 5 | Dormant | quiet, 1 order |
  | 6 | Lapsed | no order in the last 12 months, but bought before |

  Spend is not used to assign a group; it is reported per group, which shows which group is
  worth protecting.
- **Everyone who has ever ordered is in every later snapshot** (C2), so leaving shows up as a
  move into Lapsed instead of a customer disappearing. Guests (customer `-1`) are left out: they
  cannot be followed over time.
- **Large-order customers are kept, flagged, and the result is run with and without them** (D3,
  C3). Flag: median invoice value of £1,000 or more over the whole period (184 customers, 19.7%
  of known-customer revenue). The median, so one big order does not flag a shop customer.

**H1, restated before any result (and why).** As first written, H1 ("most customers who leave
the top group drop one group first") cannot fail with these rules: a Champion ordered within 90
days, so one quarter later their last order is at most about 182 days back. They can reach At
risk only on a day or two at the boundary, and never Dormant or Lapsed. Every fall passes
through Loyal or Occasional by construction, so a "yes" would test the rules, not the customers.
The question the team actually needs answered is what happens **after** that first step:

- **H1 (restated):** of Champions who drop one step, more fall further in the next quarter than
  climb back to Champions on their own. If so, the one-step drop is an early warning worth acting
  on. If more climb back, the drop is mostly noise and needs no campaign.

**The team's belief, as a test written before the result:** "the best customers stay loyal on
their own" holds if at least 75% of Champions are still Champions two quarters later; it is
rejected below 60%; in between, it holds only in part. (No campaign data exists, so "on their
own" means "as observed".)

**The Christmas trap:** the 12-month window keeps Christmas out of frequency and spend, but not
out of recency (median days since the last order: 66 at 31 Dec Y1, 122 at 31 Mar Y2). The
main result therefore uses the two non-Christmas moves (March to June, June to September); the
December-to-March move is reported with that warning.

**Expected (written and committed before the lifecycle code existed):**

- Every customer with a first order on or before a snapshot is in exactly one group at that
  snapshot; no one else is.
- Active customers (at least one order in the 12 months) and repeat purchase rate (KPI 2: 2+
  orders / active), from the profile:

  | Snapshot | Active customers | With 2+ orders | Repeat purchase rate |
  |---|---|---|---|
  | 31 Dec Y1 | 4,205 | 2,793 | 66.4% |
  | 31 Mar Y2 | 4,318 | 2,747 | 63.6% |
  | 30 Jun Y2 | 4,313 | 2,762 | 64.0% |
  | 30 Sep Y2 | 4,363 | 2,760 | 63.3% |

- Per snapshot, the groups' spend adds up to the fact table's known-customer revenue in that
  12-month window, exactly.
- 184 customers carry the large-order flag, at every snapshot. *Corrected before running:*
  some of the 184 place their first order after December Y1, so they cannot be in the early
  snapshots. The check became "184 flagged customers in total, and no customer's flag changes
  between snapshots".
- Every move between two snapshots starts and ends in a group: the movement table adds up to the
  customers of the earlier snapshot.

### Result

Built by `databricks/05_customer_lifecycle.py` (tables `gold_customer_snapshots`,
`gold_segment_movement`, `gold_repeat_purchase_rate`, `gold_segment_retention`,
`gold_champion_paths`); charts by `scripts/07_lifecycle_charts.py`. Every expected number
matched: active customers and repeat customers at all four snapshots, spend adding up to the
fact table, every customer in exactly one group, every move accounted for.

**The group to protect: Champions.** About 700 to 800 customers (on 30 Sep Y2, 14% of all
customers in the snapshot and 17% of active ones) bring 59% to 64% of 12-month spend at every snapshot.

![Champions are 14% of customers and bring 63% of spend](docs/charts/lifecycle_customers_vs_spend.png)

| Group, 30 Sep Y2 | Customers | Share | 12-month spend | Share |
|---|---|---|---|---|
| Champions | 734 | 13.6% | £5,009,479 | 62.9% |
| Loyal | 972 | 18.0% | £1,331,765 | 16.7% |
| New | 393 | 7.3% | £212,607 | 2.7% |
| Occasional | 823 | 15.2% | £634,849 | 8.0% |
| At risk | 495 | 9.1% | £458,556 | 5.8% |
| Dormant | 946 | 17.5% | £317,817 | 4.0% |
| Lapsed | 1,049 | 19.4% | -£4,347 | 0.0% |

**The team's belief holds only in part.** Of the 681 Champions on 31 Mar Y2, 501 (73.6%) were
still Champions six months later: just under the 75% bar set beforehand, so one in four was not.
Over the six months that include Christmas (from 31 Dec Y1) it was 66.9%.

**H1 (restated) is supported: a Champion's first step down is an early warning.** Of the 138
Champions who dropped one step between March and June Y2, by September 58 (42%) had fallen
further and 42 (30%) had climbed back. Over Christmas the gap is wider: 110 (47%) fell further,
71 (30%) came back.

![Of 138 Champions who dropped one step, more fell further than came back](docs/charts/lifecycle_champion_drops.png)

**The group that is slipping: Loyal.** Half of Loyal customers drop a group every quarter
(retention 48% and 50% in the two moves without Christmas, 35% over Christmas), and only 13% to
16% move up. In those two moves, 894 Loyal customers moved down, holding £1.25M of 12-month
spend: more money than any other group's downward moves (Champions: 281 customers, £0.82M).

**KPI 3, segment retention** (same or a better group one quarter later, all customers):

| From | Dec to Mar (Christmas) | Mar to Jun | Jun to Sep |
|---|---|---|---|
| Champions | 70.5% | 79.7% | 79.9% |
| Loyal | 35.1% | 48.4% | 50.0% |
| Occasional | 23.5% | 26.7% | 36.4% |
| At risk | 50.9% | 56.4% | 62.5% |
| Dormant | 59.5% | 55.8% | 68.2% |

New is left out on purpose: a customer whose first order was in the last 90 days cannot fall
below its rank one quarter later (the same arithmetic as H1), so its retention is 100% by
construction. What matters for New is how many become repeat customers (Loyal or Champions) the
next quarter: **20% of the Christmas newcomers** (156 of 763), against 40% (151 of 376) and 43%
(139 of 325) of the newcomers of the next two quarters.

**KPI 2, repeat purchase rate:** 66.4%, 63.6%, 64.0% and 63.3% at the four snapshots.

**Sensitivity check (D3): the conclusions do not depend on the large-order customers.** Without
the 184, every retention rate moves by less than half a point, the repeat purchase rate by less
than a third of a point, and H1 and the belief test give the same answers (56 fell further vs 41
came back; 73.4% still Champions).

**Recommendations for the Head of E-commerce:**

1. **Act on a Champion's first step down, not later.** Each quarter, list the Champions who
   dropped to Loyal or Occasional (about 140 customers, £0.37M to £0.45M of 12-month spend).
   More of them fall further than come back on their own, so this is the cheapest moment to
   reach them.
2. **Treat Loyal as the leak.** Half of Loyal customers drop each quarter and few move up,
   with more spend at stake than any other group. A "next order" programme aimed at Loyal
   customers is where retention budget moves the most money.
3. **Give Christmas newcomers a reason to come back in January, and test every campaign.**
   They become repeat customers at half the rate of other newcomers. And because this data
   holds no campaigns, "on their own" is all it can show: keep a random holdout group out of
   each campaign, so its effect can be measured instead of assumed.

**Limitations:** no campaign data, so nothing here shows what contact changes; the four
12-month windows overlap, so consecutive snapshots are not independent; the data starts on
1 December Y0, so a few "New" customers at the first snapshot may have bought before; guest
orders (13.6% of revenue) cannot be followed over time; the group thresholds are fixed rules
chosen from the profile, not optimised.

## Revenue drivers

**Question:** how much of daily revenue moves with things the shop does not control: weather,
bank holidays, weekday and season? It tests the team's belief that "sales depend mostly on
weather", and hypothesis H2 (season and weekday move daily revenue far more than weather does).

**Decisions:**

- **Model the log of daily net revenue,** so effects come out in percent (a busy month lifts
  every weekday by a share, not by a fixed amount) and the few huge wholesale days do not steer
  the result. Each effect is turned back into pounds at a typical day.
- **Weather as anomalies:** each day's maximum temperature and sunshine minus the normal for
  that calendar month, plus a wet-day flag (1 mm or more). Raw weather moves with the season:
  summer is sunny and slow, so raw sunshine would look bad for sales.
- **Judge every model on days it did not see: leave one month out.** Fit on 24 months, predict
  the 25th, repeat for every month. Days inside one month resemble each other, so a random split
  of days would make every model look better than it is.
- **Only trading days are modelled:** 603 (the shop's one Saturday is a one-off and is left
  out). The shop is closed on bank holidays, so holidays enter as "day before" and "day after"
  flags.
- **Confidence intervals allow for neighbouring days being alike** (HAC standard errors),
  otherwise they would look more certain than they are.

**The four models, from simplest to fullest:**

| Model | Predicts a day's revenue from |
|---|---|
| M0. Flat | the average day |
| M1. Baseline | the average for that weekday and calendar month |
| M2. Calendar | weekday, month, year, day before and day after a bank holiday |
| M3. Calendar + weather | M2 plus temperature anomaly, sunshine anomaly, wet day |

**Expected, and the H2 test (written and committed before any model existed):**

- 603 trading days, 25 months; every day predicted exactly once, by a model that never saw its
  month. The baseline is always computable: every calendar month appears in at least two years.
- **H2 is measured by how much each step lowers the out-of-sample error.** Calendar gain = error
  of M0 minus error of M2; weather gain = error of M2 minus error of M3.
  - **H2 holds** if the calendar gain is at least 10 times the weather gain (a weather gain of
    zero or below counts as holding).
  - **H2 is rejected** if the weather gain is at least as large as the calendar gain; that would
    also be the only result that supports the team's belief.
  - In between, H2 holds only in part.
- Expected directions: Sunday below Thursday, November above February. For weather no
  direction is expected; the question is whether any weather effect is big enough to matter. A
  weather effect counts as "big enough to plan around" if a typical swing (a wet day, or one
  standard deviation of temperature or sunshine anomaly) moves a typical day by 5% or more, with
  a 95% range that excludes zero.

### Result

Analysis in [`analysis/06_revenue_drivers.ipynb`](analysis/06_revenue_drivers.ipynb) (outputs
saved, readable on GitHub). Every expected count matched: 603 trading days, 25 months, every day
predicted once by models that never saw its month. One change from the plan, stated in the
notebook: "year" enters as a straight-line trend, because the opening December (Y0) is the only month of
its year and a Y0 term cannot be estimated when that month is left out. The main error measure (MAPE)
was named in the notebook before the results were printed; the verdict is given on two measures.

**H2 holds, by the rule written beforehand.** The calendar cuts the out-of-sample error by 15.1
points; adding weather cuts it by 0.26 more, about 58 times less (the bar was 10). The same
verdict on the second error measure. The team's belief that sales depend mostly on weather is
not supported.

![The calendar explains daily revenue; weather adds almost nothing](docs/charts/drivers_model_error.png)

| Model | Error on unseen months (MAPE) | RMSE (log) |
|---|---|---|
| M0. Flat | 47.7% | 53.6% |
| M1. Baseline | 37.2% | 44.4% |
| M2. Calendar | 32.6% | 38.9% |
| M3. Calendar + weather | 32.4% | 38.8% |

**The effects, each with the others held fixed** (typical trading day £27,660; full table in
the notebook):

![Season and weekday move revenue far more than weather; only rain shows a lift](docs/charts/drivers_effects.png)

- **Season:** November +163% against February (+£45,000 a day; 95% range +£35,000 to +£56,600),
  October +101%, September +67%. The Christmas run-up starts in September.
- **Weekday:** Sunday -55% against Thursday (-£15,100), Friday -23%, Wednesday -18%, Monday -10%.
- **Around bank holidays:** the day before -26%, the day after -24% (9 days each, so wide ranges).
- **Trend:** +2.3% a year, range -4.9% to +10.0%: no clear growth between the two years.
- **Temperature and sunshine:** no measurable effect (under 1% for a typical swing, ranges on
  both sides of zero).
- **Rain is the one weather exception.** A wet day: +10% (+£2,800; 95% range +£440 to +£5,360),
  which meets the bar set beforehand. Plausible (people stay in and shop online), but not
  robust: modelled in pounds instead of log, it is +6% with a range that crosses zero. Read it
  as "probably a small lift on rainy days", not a planning rule.
- **Why the anomalies mattered:** with raw sunshine and no calendar, each hour of sun looks like
  -1.6% (a range that excludes zero). That is "summer is slow" in disguise; with the calendar in
  the model it disappears.

**Recommendations for the Head of E-commerce:**

1. **Plan campaigns by the calendar, not the forecast.** Start the Christmas push in September,
   when revenue is already two thirds above February, and put the budget into September to
   November. Weather-triggered campaigns would chase an effect that is small at best.
2. **Use the weekday pattern.** Thursday is the strongest day and Sunday brings less than half
   of it: compare daily results like for like (this Sunday with last Sunday, not with Thursday),
   and when a campaign is tested, compare it on the same weekdays.
3. **Treat the days around bank holidays as short days** (about a quarter below normal) when
   reading daily results and setting targets, and test the rain lift with a small rainy-day
   email before building anything on it.

**Limitations:** the model leaves about half of day-to-day variation unexplained (in-sample R²
0.53), mostly large wholesale orders that no calendar or weather predicts; December is
predicted worst, because revenue falls away inside the month as Christmas approaches, which a
month term cannot capture; London weather stands in for the weather of all UK customers; two
years give only two of each month, so each month's effect rests on about 50 days.

## Self-service (dashboard and Genie)

**Question:** can the marketing team answer routine data questions themselves, and how far can
they trust the answers? A dashboard answers the questions the team already knows it will ask.
[Genie](https://docs.databricks.com/aws/en/genie/) is for the rest: a question typed in plain
English, which Genie turns into SQL, runs, and answers with a table. It tests hypothesis H3:
the assistant answers simple totals well, but fails more often on questions that need a
business rule.

**Decisions:**

- **The dashboard is built from a script, and its definition is kept in this repo,** like every
  other step: it can be rebuilt exactly and reviewed line by line. Three pages: revenue,
  customer groups, revenue drivers. Every number on it is checked against this README.
- **Genie sees the business tables only:** the star schema (`fact_order_lines` and its four
  dimensions), `gold_daily_revenue` and the five customer lifecycle tables, 11 tables in all,
  each with table and column descriptions. Not bronze, silver or the reference files: more
  tables would mean more ways to be wrong (removed rows, postage lines, raw stock codes).
- **Two rounds, the same 40 questions.** Round 1 gives Genie the table and column descriptions
  only, which is what a team has on day one. Round 2 adds written instructions and example SQL
  for the business rules. Round 1 tests H3; round 2 shows how much writing the rules down fixes.

**The test, written and committed before the Genie space existed:**

- **40 questions** in [`genie/questions.csv`](genie/questions.csv): 20 simple (a total, a count,
  a top item, read straight from one obvious column) and 20 that need a business rule. Each has
  the SQL that answers it correctly and the answer, worked out by
  `scripts/08_ground_truth.py`, then checked by hand: against numbers already in this README
  (Champions' 62.9% of spend, the £2,568,806 from guests, the 2.43% cancellation rate) or by a
  second query written a different way.
- **The business rules the 20 rule questions need:**
  - gross sales leave cancellations out, and a cancellation is not an order;
  - guests (customer `-1`) are not customers, and 23 customers only ever cancelled, so they
    never placed an order;
  - active customers exclude Lapsed;
  - lifecycle numbers are read at one snapshot date, and three tables hold two populations
    (all customers and without large-order customers), so adding up both counts everyone twice;
  - daily averages use trading days only (the shop is closed on Saturdays, bank holidays and
    24 to 31 December);
  - "outside the UK" uses the country on the order line, not the customer's home country.
- **Grading:** counts and dates must match exactly; money to the pound (a cancellation total
  counts with either sign); percentages to 0.1 point (0.6326 and 63.26% are the same answer);
  temperature to 0.1 degree; names ignore letter case, with listed alternatives (Ireland or
  EIRE). For a "which" question the right item must come first. A script proposes each
  verdict; every answer is then read by hand, and each wrong one gets one failure type:
  **wrong rule, wrong table, wrong filter or date, misread question, or no answer.**
- **Each question is asked once per round, in a new conversation,** so an earlier answer cannot
  help a later one. Genie can answer the same question differently on a second try; that is
  noted as a limitation, not averaged away.

**The H3 test:** accuracy = correct answers / 20, separately for simple and rule questions, in
round 1.

- **H3 holds** if simple accuracy is at least 20 points above rule accuracy (4 questions of 20).
- **H3 is rejected** if rule accuracy is equal to or above simple accuracy.
- In between, H3 holds only in part. With 20 questions per type, one question is 5 points, so a
  gap below 20 points could be chance.

**Round 2 is worth it** if rule accuracy rises by at least 20 points and simple accuracy falls by
no more than one question.

**Expected:** round 1 simple 80% to 95%, rule 40% to 65%; round 2 rule 75% or more. The rule
questions most likely to fail in round 1, and how (each wrong answer below was computed, so a
grader can recognise it):

| Question | Correct answer | Likely wrong answer, and why |
|---|---|---|
| R05 customers who placed an order | 5,852 | 5,875 or 5,876: counts the customer table, including those who only cancelled, or the guest row |
| R04 customers who ordered in Y2 | 4,213 | 4,231: counts the guest row and customers who only cancelled |
| R14 average daily revenue in Y2 | £31,625 | £26,278: averages over all 343 calendar days, closed days included |
| R10 repeat purchase rate | 63.26% | 63.54% (the other population) or both rows side by side |
| R12 customers who moved down | 1,630 | another snapshot pair, or all pairs added up |
| R17 share of revenue outside the UK | 14.57% | 14.25%: uses the customer's home country |
| R20 biggest group of active customers | Loyal | Lapsed: the biggest group overall, but not active |

### Result

**The dashboard** is built and published by `scripts/11_dashboard.py`; its definition is
[`dashboards/online_retail.lvdash.json`](dashboards/online_retail.lvdash.json) and can be
imported into any Databricks workspace. Three pages: Revenue (four headline numbers, net revenue
by month, top products, top countries outside the UK), Customer groups (four headline numbers,
customers per group at each snapshot, KPI 3 retention, where dropping Champions went) and
Revenue drivers (average trading day by month, weekday, around bank holidays, wet or dry, with
the model result stated). Before publishing, the script runs all 11 dataset queries and checks
seven headline numbers against this README (net revenue, customers who ordered, cancelled share,
active customers, Champions, Champions' share of spend, repeat purchase rate): all match.

**Genie:** answers in [`genie/round1_answers.csv`](genie/round1_answers.csv) and
[`genie/round2_answers.csv`](genie/round2_answers.csv) (Genie's SQL, result and text for every
question), the hand verdicts in [`genie/review.csv`](genie/review.csv), the scores in
[`genie/summary.md`](genie/summary.md).

| Question type | Round 1 (table descriptions only) | Round 2 (written rules added) |
|---|---|---|
| Simple (20) | 19, 95% | 18, 90% |
| Business rule (20) | 13, 65% | 20, 100% |
| **All 40** | **32, 80%** | **38, 95%** |

**H3 holds, by the rule written beforehand.** On day one, simple questions scored 30 points
above rule questions (the bar was 20). **Round 2 is worth it,** also by the rule written
beforehand: rule questions rose 35 points (the bar was 20) and simple questions fell by one.

**Why round 1 failed: seven of the eight wrong answers broke one of three business rules.**

- **A cancellation is not an order** (R04, R05, R06). Genie counted customers who only ever
  cancelled as customers who ordered (4,230 and 5,875 instead of 4,213 and 5,852), and divided
  net revenue by all invoices, cancellations included, for an average order value of £422
  instead of £506.
- **The shop is closed on some days** (R14, R19). Daily averages included Saturdays, bank
  holidays and Christmas week: £26,278 instead of £31,625 a day in Y2.
- **Two populations in one table** (R07, R10). Genie returned both rows (all customers, and
  without large-order customers) and either listed both or led with the wrong one.
- **The eighth was a simple question** (S03): Genie found the EU countries with a text match on
  "EU", which also matches the region "Europe outside the EU": 23 instead of 19.

The wrong answers sounded as sure as the right ones ("The average daily revenue in [Y2] was
26,277.63"), so the text gives a reader no warning; only the SQL does. Of the seven failures
predicted beforehand, four happened (R05, R10 and R14 with exactly the predicted number, R04 one
off); R12, R17 and R20 were answered correctly, and R06, R07 and R19 failed without being
predicted.

**Round 2: twelve lines of rules and five example queries fixed every rule question, and broke
two simple ones.** Genie applied the new rules where they did not belong: it left cancellation
lines out when counting products sold (S02: 4,724 instead of 4,738, a defensible reading of
"sold", so partly a flaw in the question) and used only trading days for a weather question
(S18). Rules need a stated scope, and a set of test questions to rerun after every change:
these two would have gone unnoticed without one.

**Recommendations for the Head of E-commerce:**

1. **Hand Genie to the team with the rules written in, not on day one.** With table
   descriptions only, one rule question in three was wrong; with twelve lines of rules, none
   were.
2. **Trust totals, counts and top lists; read the SQL for anything about customers, orders,
   daily averages or customer groups.** Those are where the rules live, and a wrong answer looks
   exactly like a right one.
3. **Keep these 40 questions as a test, and rerun them after every change to the instructions.**
   Round 2 showed that a rule added to fix one question can break another.

**Limitations:** each question was asked once per round, and Genie can answer differently on a
second try; 20 questions per type means one question is 5 points; the round 2 example queries
use the same patterns as some test questions (on other dates), so 100% is what writing the rules
down achieves for questions the rules cover, not for every new kind of question; the dashboard's
layout was built from a script and checked by its numbers, and still needs a reader's eye.

## How to reproduce

Requirements: Python 3, MySQL 8 or later (`brew install mysql`, then
`brew services start mysql`), run from the repo root.

1. Download the dataset (see Data source) and unzip `online_retail_II.xlsx` into `data/raw/`.
2. Create the Python environment:
   ```bash
   python3 -m venv .venv
   .venv/bin/pip install -r requirements.txt
   ```
3. Convert the Excel file to one CSV. It stops with an error if the row count is not 1,044,848:
   ```bash
   .venv/bin/python scripts/01_xlsx_to_csv.py
   ```
4. Allow MySQL to load a local file (once per MySQL install):
   ```bash
   mysql -u root -e "SET PERSIST local_infile = 1;"
   ```
5. Build, load and check the source database, always in this order (`01` drops the table):
   ```bash
   mysql -u root < sql/mysql/01_schema.sql
   mysql -u root --local-infile=1 < sql/mysql/02_load.sql
   mysql -u root -t < sql/mysql/03_checks.sql
   ```
   The load prints `0` (warnings), and every check prints `PASS`.

These commands assume a local MySQL `root` user without a password, the Homebrew default. If
yours needs a password, add `-p` to each `mysql` command; never commit a password.

6. Connect to Databricks (a free Databricks Free Edition
   account is enough). Add a profile to `~/.databrickscfg`, outside this repo:
   ```
   [online-retail]
   host      = https://<your-workspace>.cloud.databricks.com
   auth_type = external-browser
   ```
   Then run the check; the first run opens the browser to log in, and the login is cached
   outside the repo, so no password or token is stored in the project:
   ```bash
   .venv/bin/python scripts/00_check_databricks.py
   ```
   The scripts run their SQL on the workspace's SQL warehouse (Free Edition comes with one,
   found automatically); to use another, set `DATABRICKS_WAREHOUSE_ID`.
7. Extract from MySQL, upload, and fetch the weather and holiday files:
   ```bash
   .venv/bin/python scripts/02_extract_from_mysql.py
   .venv/bin/python scripts/03_upload_to_databricks.py
   .venv/bin/python scripts/05_fetch_reference_data.py
   ```
8. Build the lakehouse, in this order. Each run prints a link to the run page and the
   notebook's summary, and fails if any check fails:
   ```bash
   .venv/bin/python scripts/04_run_notebook.py 01_bronze
   .venv/bin/python scripts/04_run_notebook.py 02_silver
   .venv/bin/python scripts/04_run_notebook.py 03_gold_daily
   .venv/bin/python scripts/04_run_notebook.py 04_star_schema
   .venv/bin/python scripts/04_run_notebook.py 05_customer_lifecycle
   .venv/bin/python scripts/07_lifecycle_charts.py
   ```
9. Reconcile MySQL, bronze, silver, gold and the star schema day by day (exits with an error if any difference
   is unexplained), and test that the check catches planted errors:
   ```bash
   .venv/bin/python scripts/06_reconcile.py
   .venv/bin/python scripts/06_reconcile.py --self-test
   ```
10. Run the revenue drivers notebook (writes its outputs and the two charts):
    ```bash
    .venv/bin/jupyter nbconvert --to notebook --execute --inplace analysis/06_revenue_drivers.ipynb
    ```
11. Work out the correct answers to the 40 Genie test questions:
    ```bash
    .venv/bin/python scripts/08_ground_truth.py
    ```
12. Build, check and publish the dashboard (stops if a headline number differs from this README):
    ```bash
    .venv/bin/python scripts/11_dashboard.py
    ```
13. Test Genie: create the space, ask the 40 questions, add the written rules, ask again. Each
    round takes about 15 minutes. Read every answer by hand into `genie/review.csv`, then score:
    ```bash
    .venv/bin/python scripts/09_genie_space.py --round 1
    .venv/bin/python scripts/10_genie_eval.py ask --round 1
    .venv/bin/python scripts/09_genie_space.py --round 2
    .venv/bin/python scripts/10_genie_eval.py ask --round 2
    .venv/bin/python scripts/10_genie_eval.py score
    ```
    Genie can answer the same question differently on another run, so your answers may differ
    slightly from the saved ones.

## Data source

- **Order data:** Chen, D. *Online Retail II* [Dataset]. UCI Machine Learning
  Repository. [https://doi.org/10.24432/C5CG6D](https://doi.org/10.24432/C5CG6D). Licence
  CC BY 4.0. Download the zip from the
  [dataset page](https://archive.ics.uci.edu/dataset/502/online+retail+ii) and unzip it into
  `data/raw/` (the file is not in this repo).
- **Dates in this project's reports:** years are labelled instead of named. Y0 is the opening
  December (the first month of data), Y1 the first full year, Y2 the final year, which ends in
  early December. Reconciliation files number the days (Day 1 is the first day of data). The
  source file, the code and the Genie test questions keep the calendar dates.
- **Weather:** [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api),
  free, no key needed.
- **Bank holidays:** the [`holidays`](https://pypi.org/project/holidays/) Python package,
  England.

## Project structure

```
scripts/
  00_check_databricks.py       Databricks connection check (browser login, no secrets)
  01_xlsx_to_csv.py            Excel to one CSV: sheet overlap removed, row count check, checksum
  02_extract_from_mysql.py     MySQL to Parquet, fixed types, checked against MySQL
  03_upload_to_databricks.py   schema, landing volume, upload with size check
  04_run_notebook.py           copy a notebook to the workspace and run it on serverless
  05_fetch_reference_data.py   London weather and England bank holidays, landed as files
  06_reconcile.py              day-by-day reconciliation of every hop, key check, self-test
  07_lifecycle_charts.py       the two customer-lifecycle charts in docs/charts/
  08_ground_truth.py           the correct answer to each Genie test question, from SQL
  09_genie_space.py            the Genie space: round 1 tables only, round 2 adds the written rules
  10_genie_eval.py             asks Genie the 40 questions, grades them, scores the rounds
  11_dashboard.py              builds, checks and publishes the three-page dashboard
sql/mysql/
  01_schema.sql        database online_retail and table raw_order_lines, comments per column
  02_load.sql          LOAD DATA from the CSV, empty fields to NULL, warning count
  03_checks.sql        19 checks with expected numbers, all PASS
sql/reconcile/         queries for the reconciliation; daily_metrics.sql runs unchanged on both engines
databricks/
  01_bronze.py         bronze_order_lines: as received, lineage columns, checks against MySQL
  02_silver.py         silver_order_lines and silver_rejected_lines: rules S1 to S10, checks
  03_gold_daily.py     gold_daily_revenue: one row per day, weather, bank holidays, checks
  04_star_schema.py    fact_order_lines and 4 dimensions, declared keys, checks
  05_customer_lifecycle.py  customer groups at 4 snapshots, movement, KPIs 2 and 3, H1 test
genie/
  questions.csv        the 40 test questions, their ground-truth SQL and answers
  space.json           what Genie sees: the 11 business tables
  instructions.json    the written rules and example SQL added in round 2
  round1_answers.csv   Genie's SQL, result and text answer per question (round 2 the same)
  review.csv           the hand verdict and failure type for every answer
  summary.md           accuracy by question type and round, H3 verdict
dashboards/online_retail.lvdash.json   the dashboard definition (importable in Databricks)
analysis/
  06_revenue_drivers.ipynb   four models, leave-one-month-out test, effects in pounds, checks
docs/reconciliation/   issue log, summary and the day-by-metric result
docs/star_schema.md    the star schema diagram and the rules for querying it
docs/charts/           charts used in this README
docs/                  schema diagram, charts and the stakeholder memo (later)
data/raw/              the downloaded dataset and the CSV (gitignored)
data/export/           the Parquet files sent to Databricks (gitignored)
requirements.txt       the Python packages and versions
```
