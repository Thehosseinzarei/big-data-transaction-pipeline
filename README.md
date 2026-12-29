# Big Data Transaction Pipeline

An end-to-end ETL pipeline for large-scale financial transaction data,
built with **Python, pandas and SQL (SQLite)**. It streams a raw
transaction extract in chunks, cleans and validates every record, loads
the result into a relational database, and produces aggregated reports
and charts — the same shape of work I did for 12+ years with
financial-services data, rebuilt as a clean, reproducible project.

## What it does

| Stage | How |
|---|---|
| **Extract** | Reads the raw CSV in 50k-row chunks, so memory use stays constant no matter how large the file is |
| **Transform** | Normalises category/channel/currency casing and whitespace, parses dates and amounts, and validates every row against business rules (non-EUR rows are rejected, never summed as euros) |
| **Load** | Writes clean records into SQLite with indexes on date and category |
| **Report** | Aggregates with SQL: monthly totals, category and channel breakdowns, top merchants, top customers |
| **Visualise** | Monthly volume and category charts (matplotlib) |

Every rejected row is counted by reason, so each run ends with a
data-quality summary instead of silently swallowing bad records:

```json
{
  "rows_read": 253750,
  "dropped_bad_date": 507,
  "dropped_missing_amount": 2466,
  "dropped_missing_merchant": 2411,
  "dropped_negative_amount": 1197,
  "duplicates_removed": 3567,
  "rows_loaded": 243602,
  "runtime_seconds": 12.65,
  "quality_rate_pct": 96.0
}
```

## Quick start

```bash
pip install -r requirements.txt
python generate_data.py     # 250k synthetic transactions -> data/
python pipeline.py          # clean, load, report -> output/
```

`generate_data.py` creates a realistic messy dataset (duplicates,
missing values, inconsistent casing, negative amounts, broken dates)
so the pipeline can be demoed end-to-end without any private data.
Point `--input` at a real extract with the same columns to run it on
your own data; `--rows` and `--chunk-size` scale it up.

## Output

```
output/
├── transactions.db        # cleaned data in SQLite
├── monthly_totals.csv     # transactions + EUR total per month
├── category_breakdown.csv
├── channel_breakdown.csv
├── top_merchants.csv
├── top_customers.csv
├── monthly_volume.png
├── category_totals.png
└── run_summary.json       # data-quality report for the run
```

## Tests

```bash
python -m unittest discover -s tests
```

Covers amount parsing (including formatted text like `€1,234.56` and
`1.234,56`), every rejection reason in `clean_chunk` (including a
non-EUR currency row), de-duplication
across chunk boundaries, and the monthly report totals.

## Tech

Python 3 · pandas · NumPy · SQLite (SQL aggregation) · matplotlib

## About the author

**Hossein Zarei Karyani** — big data, Python automation and SQL
reporting specialist with 12+ years of financial-services data
experience, now MSc Computer Science student at the University of
Eastern Finland, Joensuu.
[Portfolio](https://thehosseinzarei.github.io/) ·
[LinkedIn](https://www.linkedin.com/in/thehosseinzarei/)

## License

MIT
