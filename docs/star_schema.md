# Star schema

The reporting model in `workspace.online_retail`, built by `databricks/04_star_schema.py`. One fact
table of product order lines in the middle, four dimensions around it, each joined by one key.
Primary and foreign keys are declared in Unity Catalog (informational: Databricks does not enforce
them, so the notebook checks them: unique keys, no orphans).

```mermaid
erDiagram
    dim_date ||--o{ fact_order_lines : "date"
    dim_customer ||--o{ fact_order_lines : "customer_id"
    dim_product ||--o{ fact_order_lines : "stock_code"
    dim_country ||--o{ fact_order_lines : "country"

    fact_order_lines {
        bigint line_id PK "same id as MySQL and every layer"
        string invoice "C... = cancellation"
        timestamp invoice_date
        date date FK
        bigint customer_id FK "-1 = guest or unknown"
        string stock_code FK
        string country FK
        bigint quantity "negative on cancellations"
        decimal price "GBP, per line"
        decimal revenue "quantity x price; SUM = net revenue"
        boolean is_cancellation
    }
    dim_date {
        date date PK
        int year
        int quarter
        string year_quarter "Q4 2010"
        string year_month "2010-12"
        int day_of_week "1 = Monday"
        boolean is_trading_day
        boolean is_partial_quarter
        boolean is_snapshot_date "4 quarter ends"
        double temp_max_c "London"
        double precipitation_mm "London"
        double sunshine_hours "London"
        boolean is_wet_day "1 mm or more"
        boolean is_bank_holiday "England"
        string holiday_name
    }
    dim_customer {
        bigint customer_id PK "-1 = guest or unknown"
        string customer_label
        boolean is_unknown
        string home_country "country of most lines"
        bigint country_count
        date first_order_date
        date last_order_date
    }
    dim_product {
        string stock_code PK "upper-case"
        string description "name on most lines"
        bigint name_count "596 products renamed"
        date first_sold_date
        date last_sold_date
    }
    dim_country {
        string country PK "as in the source"
        string country_name "EIRE = Ireland"
        string region "UK, EU, Europe outside the EU, Rest of world, Unknown"
        boolean is_uk
    }
```

`dim_date` also has `month`, `month_name`, `weekday`, `is_weekend`, `temp_mean_c` and `rain_mm`
(left out of the drawing to keep it readable). Every column has a description in the catalog.

## What each table is for

| Table | Rows | One row per | Use it for |
|---|---|---|---|
| `fact_order_lines` | 1,021,268 | product order line, sales and cancellations | anything you add up: revenue, units, lines, invoices |
| `dim_date` | 739 | calendar day | time, season, weekday, weather, bank holidays, quarter-end snapshots |
| `dim_customer` | 5,876 | customer, plus `-1` | customer groups (Phase 5), first and last order |
| `dim_product` | 4,738 | stock code | product names and rankings |
| `dim_country` | 43 | country | country and region views |

## Rules worth knowing before you query

- **`SUM(revenue)` on the fact is net revenue.** Only product lines are in it; cancellations are
  negative lines, on the day they happened. Postage, fees and adjustments stay in
  `silver_order_lines`.
- **Customer `-1` is "Guest or unknown":** 227,089 lines, £2,568,806 (13.6% of net revenue). It
  joins like any customer, so no report loses that revenue; filter `is_unknown = false` for
  customer analyses.
- **Country is on the fact line, not only on the customer.** Guests have a country too, and 12
  customers ordered from two countries; `dim_customer.home_country` is the one on most of their
  lines.
- **Price is on the fact line, not on the product:** 4,249 of 4,724 products sold at more than
  one price.
- **Closed days are in `dim_date` with `is_trading_day = false`** (Saturdays, bank holidays,
  24 to 31 December), so a day without sales is never mistaken for a missing day.
