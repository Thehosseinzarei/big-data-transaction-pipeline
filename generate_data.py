"""Generate a large, deliberately messy synthetic transaction dataset.

The output mimics raw extracts from financial-services systems: duplicate
rows, missing values, inconsistent category casing, negative amounts and a
few unparseable dates are injected on purpose so the pipeline has real
cleaning work to do.

Usage:
    python generate_data.py [--rows 250000] [--out data/transactions_raw.csv]
"""

import argparse

import numpy as np
import pandas as pd

CATEGORIES = ["Groceries", "Transport", "Utilities", "Dining", "Shopping",
              "Healthcare", "Entertainment", "Transfer", "Salary", "Fees"]
CHANNELS = ["card", "mobile", "online", "atm", "branch"]
MERCHANTS = {
    "Groceries": ["Market A", "Market B", "Fresh Store"],
    "Transport": ["City Transit", "Fuel Station", "Taxi Co"],
    "Utilities": ["Power Grid", "Water Works", "Telecom One"],
    "Dining": ["Cafe Central", "Bistro North", "Pizza Place"],
    "Shopping": ["Mall Store", "Online Shop", "Bookstore"],
    "Healthcare": ["Pharmacy", "Clinic", "Dental Care"],
    "Entertainment": ["Cinema", "Streaming Service", "Gym"],
    "Transfer": ["Internal Transfer", "External Transfer"],
    "Salary": ["Employer Payroll"],
    "Fees": ["Service Fee", "ATM Fee"],
}


def generate(rows: int, seed: int = 42) -> pd.DataFrame:
    rng = np.random.default_rng(seed)

    category = rng.choice(
        CATEGORIES, size=rows,
        p=[0.22, 0.12, 0.10, 0.12, 0.14, 0.06, 0.07, 0.08, 0.04, 0.05],
    )
    merchant = np.array([rng.choice(MERCHANTS[c]) for c in category])
    channel = rng.choice(CHANNELS, size=rows, p=[0.45, 0.25, 0.18, 0.07, 0.05])
    customer_id = rng.integers(1000, 6000, size=rows)

    # Amounts: log-normal spending; salary is a large credit.
    amount = np.round(rng.lognormal(mean=3.4, sigma=0.9, size=rows), 2)
    salary_mask = category == "Salary"
    amount[salary_mask] = np.round(
        rng.normal(2800, 600, size=salary_mask.sum()), 2)

    start = np.datetime64("2025-01-01")
    days = rng.integers(0, 365, size=rows)
    dates = start + days.astype("timedelta64[D]")

    df = pd.DataFrame({
        "transaction_id": np.arange(1, rows + 1),
        "customer_id": customer_id,
        "transaction_date": pd.Series(dates).dt.strftime("%Y-%m-%d"),
        "category": category,
        "merchant": merchant,
        "channel": channel,
        "amount_eur": amount,
        "currency": "EUR",
    })

    # --- Inject realistic data-quality problems ---------------------------
    # 1) Exact duplicate rows (~1.5%)
    dupes = df.sample(frac=0.015, random_state=seed)
    df = pd.concat([df, dupes], ignore_index=True)

    # 2) Missing merchants / amounts (~1% each)
    for col in ("merchant", "amount_eur"):
        mask = rng.random(len(df)) < 0.01
        df.loc[mask, col] = np.nan

    # 3) Inconsistent casing / whitespace in category and channel
    mask = rng.random(len(df)) < 0.08
    df.loc[mask, "category"] = df.loc[mask, "category"].str.upper()
    mask = rng.random(len(df)) < 0.05
    df.loc[mask, "channel"] = " " + df.loc[mask, "channel"].astype(str) + " "

    # 4) Negative amounts that are not refunds (~0.5%)
    mask = (rng.random(len(df)) < 0.005) & (df["category"] != "Salary")
    df.loc[mask, "amount_eur"] = -df.loc[mask, "amount_eur"].abs()

    # 5) A handful of broken dates
    mask = rng.random(len(df)) < 0.002
    df.loc[mask, "transaction_date"] = "not-a-date"

    return df.sample(frac=1.0, random_state=seed).reset_index(drop=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=250_000)
    parser.add_argument("--out", default="data/transactions_raw.csv")
    args = parser.parse_args()

    df = generate(args.rows)
    df.to_csv(args.out, index=False)
    print(f"Wrote {len(df):,} rows (incl. injected duplicates) to {args.out}")


if __name__ == "__main__":
    main()
