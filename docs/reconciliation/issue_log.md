# Reconciliation issue log

Every difference found between MySQL and Databricks, or between two layers of the pipeline,
with its cause and what was done about it. Status is one of **fixed** (it was an error and the
pipeline was changed), **by design** (a known, intended difference, with a test that proves
its size), or **open** (not yet explained). The reconciliation is done when nothing is open.

Latest run: `scripts/06_reconcile.py`, 2026-12-10 (hops 1 to 4; hop 4, the star schema, added in Phase 4: 4,228 of 4,228 match), result in `summary.md`.
**Open issues: 0.**

| # | Where | What | Size | Cause | Status |
|---|---|---|---|---|---|
| I-1 | Hop 1, MySQL vs bronze | Distinct stock codes per day higher in bronze | 181 of 604 days, +1 to +26 codes a day; 5,132 vs 5,305 in total | MySQL's text collation ignores letter case | by design |
| I-2 | MySQL vs silver, whole table | Distinct stock codes: 5,132 in MySQL, 5,131 in silver | 1 code | `47503J ` with a trailing space; MySQL keeps it apart | by design |
| I-3 | Hop 2, bronze vs silver | Silver has 17,844 fewer rows than bronze and MySQL | 17,844 rows, £54,431.92 | Cleaning rules S1 to S4 | by design |
| I-4 | Hop 3, silver vs gold | Gold has 739 days, silver 604 | 135 days | Gold holds every calendar day; the shop was closed on the others | by design |
| I-5 | Excel to CSV (Phase 1) | Stacking the two sheets gave 1,067,371 rows instead of 1,044,848 | 22,523 rows | 1 to 9 Dec 2010 is in both sheets | fixed |
| I-6 | MySQL to Parquet (Phase 2) | Prices arrived as floats instead of exact decimals | every row | `pandas.read_sql` turns decimals into floats by default | fixed |

## I-1. Stock codes that differ only in letter case

**Found:** Phase 1 (two counts of the same table: 5,132 in MySQL, 5,305 in Python), confirmed
per day in Phase 3.

**Cause:** the MySQL database uses the collation `utf8mb4_0900_ai_ci`, where `ci` means *case
insensitive*. To MySQL, `85123A` and `85123a` are the same text, so `COUNT(DISTINCT
stock_code)` and `GROUP BY stock_code` merge them. Spark compares text exactly and keeps them
apart. 173 codes exist in both spellings.

**Proof of size:** on each day, the gap must equal the number of codes sold that day in two
spellings, counted independently in bronze (`sql/reconcile/two_spelling_codes.sql`). It does,
on all 181 days with a gap, so every one of those rows is marked "explained" by a test, not by
hand. On the other 423 days no code was sold in two spellings, and the counts match.

**Action:** none in the copy, which must stay identical to the source. Silver upper-cases stock
codes (rule S5): 160 of 171 comparable pairs have the same description, the other 11 are
wording changes of the same item.

**Lesson for anyone reporting from MySQL:** a product count or a product ranking from the
source database merges these codes silently, and one from Databricks bronze splits them.
Product reporting should use silver, where the rule is explicit.

## I-2. A stock code with a trailing space

**Found:** Phase 2, comparing distinct codes after rule S5 (5,131) with MySQL (5,132).

**Cause:** one row has the code `47503J ` (with a space at the end). MySQL's 0900 collations do
not ignore trailing spaces (`NO PAD`), so MySQL counts it as its own code. Silver trims it.

**Action:** none needed; silver trims it (rule S5). It does not show in the daily hop 1 check,
because MySQL and bronze both keep the raw code.

## I-3. Rows removed by the cleaning rules

**Cause:** rules S1 to S4 remove 17,844 rows on the way to silver: 11,812 extra copies of exact
duplicates (£54,228.42), 6,014 zero-price lines (£0), 14 test lines (£203.50), and the 4 lines
of two giant orders reversed within minutes (£0).

**Proof of size:** hop 2 adds silver and `silver_rejected_lines` back together and compares
them with bronze, per day: 3,020 of 3,020 comparisons match, and every `line_id` from 1 to
1,044,848 is in exactly one of the two tables.

## I-4. Days without orders

**Cause:** `gold_daily_revenue` holds every calendar day, so a closed day reads as 0 and is
never mistaken for missing data. The shop does not trade on Saturdays (1 traded in two years),
on bank holidays (0 of 21), or from 24 to 31 December.

**Proof of size:** hop 3 compares all 739 days, counting a day without silver rows as 0: 4,434
of 4,434 comparisons match.

## I-5. The two Excel sheets overlap (fixed)

**Cause:** the UCI file splits one database into two yearly sheets, and 1 to 9 December 2010 is
in both: 22,523 rows and the same 1,088 invoices, twice.

**Fix:** decision P1. `scripts/01_xlsx_to_csv.py` keeps sheet 2 only from 2010-12-10 and stops
with an error if the result is not 1,044,848 rows.

## I-6. Exact prices became floats in the extract (fixed)

**Cause:** `pandas.read_sql` converts exact decimals to floats by default (`coerce_float=True`).
A float cannot store most 3-decimal prices exactly, so sums can drift by fractions of a penny.

**Caught by:** the fixed Parquet schema in `scripts/02_extract_from_mysql.py`, which refused
float values for a `decimal(10,3)` column.

**Fix:** `coerce_float=False`. The extract's total then equals MySQL's to the 3rd decimal,
which is what makes the exact, no-tolerance comparison in this reconciliation possible.

## Does the check itself work?

A reconciliation that only ever reports "match" has not been tested. `python
scripts/06_reconcile.py --self-test` reads bronze through a copy with two planted errors: one
row deleted (line 500000) and one price raised by £0.001 (line 1). Result of the latest run:
both caught, as unexplained rows on the right days, to the third decimal (2009-12-01 revenue
+0.012, which is 12 units × £0.001; 2010-11-29 one order line, one unit and £1.28 missing).
