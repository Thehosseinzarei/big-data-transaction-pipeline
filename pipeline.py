"""Big-data transaction ETL pipeline.

Stages
------
1. EXTRACT   Stream the raw CSV in chunks (constant memory, scales to
             files far larger than RAM).
2. TRANSFORM Clean and validate every chunk with pandas: parse dates,
             normalise text fields, drop duplicates and invalid rows,
             and count every rejection reason for the quality report.
3. LOAD      Write the clean records into SQLite.
4. REPORT    Aggregate with SQL (monthly totals, category and channel
             breakdowns, top merchants), export CSV reports and charts,
             and write a JSON run summary.

Usage:
    python generate_data.py          # create data/transactions_raw.csv
    python pipeline.py               # run the full pipeline
"""

import argparse
import json
import sqlite3
import time
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

VALID_CATEGORIES = {
    "groceries", "transport", "utilities", "dining", "shopping",
    "healthcare", "entertainment", "transfer", "salary", "fees",
}
VALID_CHANNELS = {"card", "mobile", "online", "atm", "branch"}


def parse_amounts(series: pd.Series) -> pd.Series:
    """Parse amounts that may arrive as formatted text.

    Raw extracts sometimes carry amounts like "€1,234.56", "1.234,56"
    or "1 234,56" instead of plain numbers; pd.to_numeric alone would
    turn those into NaN and the rows would be dropped as missing.
    A lone comma followed by 1-2 digits is a decimal comma, otherwise
    commas/dots are thousands separators. Anything still unparseable
    becomes NaN and is counted by the caller as a missing amount.
    """
    if pd.api.types.is_numeric_dtype(series):
        return pd.to_numeric(series, errors="coerce")

    def clean(value) -> str:
        if pd.isna(value):
            return ""
        text = str(value).strip().replace("\u00a0", " ").replace(" ", "")
        text = text.replace("€", "").replace("$", "")
        if text.upper().endswith("EUR"):
            text = text[:-3]
        if "," in text and "." in text:
            if text.rfind(",") > text.rfind("."):
                text = text.replace(".", "").replace(",", ".")
            else:
                text = text.replace(",", "")
        elif "," in text:
            head, _, tail = text.rpartition(",")
            if "," not in head and len(tail) in (1, 2):
                text = text.replace(",", ".")
            else:
                text = text.replace(",", "")
        return text

    return pd.to_numeric(series.map(clean), errors="coerce")


def clean_chunk(chunk: pd.DataFrame, stats: dict) -> pd.DataFrame:
    stats["rows_read"] += len(chunk)

    chunk = chunk.copy()
    chunk["category"] = chunk["category"].astype(str).str.strip().str.lower()
    chunk["channel"] = chunk["channel"].astype(str).str.strip().str.lower()
    chunk["merchant"] = chunk["merchant"].astype(str).str.strip()
    chunk["currency"] = chunk["currency"].astype(str).str.strip().str.upper()
    chunk["transaction_date"] = pd.to_datetime(
        chunk["transaction_date"], errors="coerce")
    chunk["amount_eur"] = parse_amounts(chunk["amount_eur"])

    def drop(mask: pd.Series, reason: str) -> pd.DataFrame:
        stats[reason] += int(mask.sum())
        return chunk.loc[~mask]

    chunk = drop(chunk["transaction_date"].isna(), "dropped_bad_date")
    chunk = drop(chunk["amount_eur"].isna(), "dropped_missing_amount")
    chunk = drop(chunk["merchant"].isin(["", "nan", "None"]),
                 "dropped_missing_merchant")
    chunk = drop(~chunk["category"].isin(VALID_CATEGORIES),
                 "dropped_bad_category")
    chunk = drop(~chunk["channel"].isin(VALID_CHANNELS),
                 "dropped_bad_channel")
    # Amounts are summed as euros everywhere downstream, so a row in
    # another currency must never slip through and be counted as EUR.
    chunk = drop(chunk["currency"] != "EUR", "dropped_bad_currency")
    # Negative amounts are only legitimate as salary reversals in this feed;
    # treat every other negative as a data error.
    chunk = drop((chunk["amount_eur"] < 0) & (chunk["category"] != "salary"),
                 "dropped_negative_amount")
    chunk = drop(chunk["amount_eur"] == 0, "dropped_zero_amount")

    chunk["transaction_date"] = chunk["transaction_date"].dt.strftime("%Y-%m-%d")
    return chunk


def run(input_csv: Path, db_path: Path, out_dir: Path,
        chunk_size: int = 50_000) -> dict:
    started = time.time()
    out_dir.mkdir(parents=True, exist_ok=True)
    stats = {"rows_read": 0, "dropped_bad_date": 0,
             "dropped_missing_amount": 0, "dropped_missing_merchant": 0,
             "dropped_bad_category": 0, "dropped_bad_channel": 0,
             "dropped_bad_currency": 0,
             "dropped_negative_amount": 0, "dropped_zero_amount": 0,
             "duplicates_removed": 0, "rows_loaded": 0}

    if db_path.exists():
        db_path.unlink()
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE transactions (
            transaction_id   INTEGER PRIMARY KEY,
            customer_id      INTEGER NOT NULL,
            transaction_date TEXT    NOT NULL,
            category         TEXT    NOT NULL,
            merchant         TEXT    NOT NULL,
            channel          TEXT    NOT NULL,
            amount_eur       REAL    NOT NULL,
            currency         TEXT    NOT NULL
        )""")
    conn.execute("CREATE INDEX idx_txn_date ON transactions(transaction_date)")
    conn.execute("CREATE INDEX idx_txn_cat  ON transactions(category)")

    seen_ids: set[int] = set()
    for chunk in pd.read_csv(input_csv, chunksize=chunk_size):
        clean = clean_chunk(chunk, stats)
        # De-duplicate on transaction_id, within the chunk and across
        # chunk boundaries.
        before = len(clean)
        clean = clean.drop_duplicates(subset="transaction_id", keep="first")
        stats["duplicates_removed"] += before - len(clean)
        fresh = ~clean["transaction_id"].isin(seen_ids)
        stats["duplicates_removed"] += int((~fresh).sum())
        clean = clean.loc[fresh]
        seen_ids.update(clean["transaction_id"].tolist())
        clean.to_sql("transactions", conn, if_exists="append", index=False)
        stats["rows_loaded"] += len(clean)
    conn.commit()

    reports = {
        "monthly_totals": """
            SELECT substr(transaction_date, 1, 7)      AS month,
                   COUNT(*)                            AS transactions,
                   ROUND(SUM(amount_eur), 2)           AS total_eur,
                   ROUND(AVG(amount_eur), 2)           AS avg_eur
            FROM transactions GROUP BY month ORDER BY month""",
        "category_breakdown": """
            SELECT category,
                   COUNT(*)                            AS transactions,
                   ROUND(SUM(amount_eur), 2)           AS total_eur,
                   ROUND(AVG(amount_eur), 2)           AS avg_eur
            FROM transactions GROUP BY category
            ORDER BY total_eur DESC""",
        "channel_breakdown": """
            SELECT channel,
                   COUNT(*)                            AS transactions,
                   ROUND(SUM(amount_eur), 2)           AS total_eur
            FROM transactions GROUP BY channel
            ORDER BY transactions DESC""",
        "top_merchants": """
            SELECT merchant, category,
                   COUNT(*)                            AS transactions,
                   ROUND(SUM(amount_eur), 2)           AS total_eur
            FROM transactions GROUP BY merchant, category
            ORDER BY total_eur DESC LIMIT 15""",
        "top_customers": """
            SELECT customer_id,
                   COUNT(*)                            AS transactions,
                   ROUND(SUM(amount_eur), 2)           AS total_eur
            FROM transactions WHERE category != 'salary'
            GROUP BY customer_id ORDER BY total_eur DESC LIMIT 15""",
    }
    frames = {}
    for name, sql in reports.items():
        frame = pd.read_sql_query(sql, conn)
        frame.to_csv(out_dir / f"{name}.csv", index=False)
        frames[name] = frame
    conn.close()

    make_charts(frames, out_dir)

    stats["runtime_seconds"] = round(time.time() - started, 2)
    stats["quality_rate_pct"] = round(
        100 * stats["rows_loaded"] / max(stats["rows_read"], 1), 2)
    with open(out_dir / "run_summary.json", "w", encoding="utf-8") as fh:
        json.dump(stats, fh, indent=2)
    return stats


def make_charts(frames: dict, out_dir: Path) -> None:
    monthly = frames["monthly_totals"]
    fig, ax = plt.subplots(figsize=(10, 4.5))
    ax.bar(monthly["month"], monthly["total_eur"], color="#1f4e79")
    ax.set_title("Monthly transaction volume (EUR)")
    ax.set_ylabel("EUR")
    plt.setp(ax.get_xticklabels(), rotation=45, ha="right")
    fig.tight_layout()
    fig.savefig(out_dir / "monthly_volume.png", dpi=150)
    plt.close(fig)

    category = frames["category_breakdown"]
    fig, ax = plt.subplots(figsize=(8, 5))
    spend = category[category["category"] != "salary"]
    ax.barh(spend["category"], spend["total_eur"], color="#2e75b6")
    ax.set_title("Total by category (EUR, excl. salary)")
    ax.invert_yaxis()
    fig.tight_layout()
    fig.savefig(out_dir / "category_totals.png", dpi=150)
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="data/transactions_raw.csv")
    parser.add_argument("--db", default="output/transactions.db")
    parser.add_argument("--out", default="output")
    parser.add_argument("--chunk-size", type=int, default=50_000)
    args = parser.parse_args()

    stats = run(Path(args.input), Path(args.db), Path(args.out),
                args.chunk_size)
    print(json.dumps(stats, indent=2))
    print(f"\nReports and charts written to {args.out}/")


if __name__ == "__main__":
    main()
