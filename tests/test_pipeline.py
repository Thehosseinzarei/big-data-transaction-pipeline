"""Unit tests for pipeline.py.

Run from the project root:
    python -m unittest discover -s tests
"""

import json
import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).parent.parent))
from pipeline import clean_chunk, parse_amounts, run  # noqa: E402

COLUMNS = ["transaction_id", "customer_id", "transaction_date",
           "category", "merchant", "channel", "amount_eur", "currency"]


def make_chunk(rows):
    return pd.DataFrame(rows, columns=COLUMNS)


def empty_stats():
    return {"rows_read": 0, "dropped_bad_date": 0,
            "dropped_missing_amount": 0, "dropped_missing_merchant": 0,
            "dropped_bad_category": 0, "dropped_bad_channel": 0, "dropped_bad_currency": 0,
            "dropped_negative_amount": 0, "dropped_zero_amount": 0}


class TestParseAmounts(unittest.TestCase):
    def test_numeric_series_passes_through(self):
        parsed = parse_amounts(pd.Series([10.5, -3.0, None]))
        self.assertEqual(parsed.iloc[0], 10.5)
        self.assertEqual(parsed.iloc[1], -3.0)
        self.assertTrue(pd.isna(parsed.iloc[2]))

    def test_formatted_text_amounts(self):
        parsed = parse_amounts(pd.Series(
            ["€1,234.56", "1.234,56", "1 234,56", "42.00", "junk", ""]))
        self.assertEqual(list(parsed.iloc[:4]),
                         [1234.56, 1234.56, 1234.56, 42.0])
        self.assertTrue(pd.isna(parsed.iloc[4]))
        self.assertTrue(pd.isna(parsed.iloc[5]))


class TestCleanChunk(unittest.TestCase):
    def test_normalises_and_counts_every_rejection_reason(self):
        chunk = make_chunk([
            (1, 10, "2025-01-05", " Groceries ", " Market ", "CARD",
             "€25.50", "EUR"),
            (2, 10, "not-a-date", "groceries", "Market", "card", 10, "EUR"),
            (3, 10, "2025-01-05", "groceries", "Market", "card", "", "EUR"),
            (4, 10, "2025-01-05", "groceries", "", "card", 10, "EUR"),
            (5, 10, "2025-01-05", "lottery", "Market", "card", 10, "EUR"),
            (6, 10, "2025-01-05", "groceries", "Market", "pigeon", 10, "EUR"),
            (7, 10, "2025-01-05", "groceries", "Market", "card", -10, "EUR"),
            (8, 10, "2025-01-05", "groceries", "Market", "card", 0, "EUR"),
            # Negative salary (a reversal) is legitimate and must survive.
            (9, 10, "2025-01-31", "salary", "Employer", "online", -100, "EUR"),
            # A dollar row must not be summed as euros downstream.
            (10, 10, "2025-01-05", "groceries", "Market", "card", 10, "USD"),
            # Currency casing/whitespace is normalised, not rejected.
            (11, 10, "2025-01-06", "groceries", "Market", "card", 5, " eur "),
        ])
        stats = empty_stats()
        clean = clean_chunk(chunk, stats)

        self.assertEqual(list(clean["transaction_id"]), [1, 9, 11])
        self.assertEqual(clean.iloc[0]["category"], "groceries")
        self.assertEqual(clean.iloc[0]["channel"], "card")
        self.assertEqual(clean.iloc[0]["merchant"], "Market")
        self.assertEqual(clean.iloc[0]["amount_eur"], 25.50)
        self.assertEqual(clean.iloc[0]["transaction_date"], "2025-01-05")
        self.assertEqual(list(clean["currency"]), ["EUR", "EUR", "EUR"])
        self.assertEqual(stats["rows_read"], 11)
        for reason in ("dropped_bad_date", "dropped_missing_amount",
                       "dropped_missing_merchant", "dropped_bad_category",
                       "dropped_bad_channel", "dropped_bad_currency",
                       "dropped_negative_amount",
                       "dropped_zero_amount"):
            self.assertEqual(stats[reason], 1, reason)


class TestRun(unittest.TestCase):
    def test_dedupes_across_chunks_and_reports_totals(self):
        rows = [
            (1, 10, "2025-01-05", "groceries", "Market", "card", 30, "EUR"),
            (2, 11, "2025-01-06", "transport", "Metro", "mobile", 10, "EUR"),
            # Same transaction_id as row 1, in a later chunk (chunk_size=2).
            (1, 10, "2025-01-05", "groceries", "Market", "card", 30, "EUR"),
            (3, 10, "2025-02-01", "groceries", "Market", "card", 20, "EUR"),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            make_chunk(rows).to_csv(tmp / "raw.csv", index=False)
            stats = run(tmp / "raw.csv", tmp / "out" / "tx.db",
                        tmp / "out", chunk_size=2)

            self.assertEqual(stats["rows_read"], 4)
            self.assertEqual(stats["duplicates_removed"], 1)
            self.assertEqual(stats["rows_loaded"], 3)
            self.assertEqual(stats["quality_rate_pct"], 75.0)

            monthly = pd.read_csv(tmp / "out" / "monthly_totals.csv")
            self.assertEqual(list(monthly["month"]), ["2025-01", "2025-02"])
            self.assertEqual(list(monthly["total_eur"]), [40.0, 20.0])

            summary = json.loads(
                (tmp / "out" / "run_summary.json").read_text())
            self.assertEqual(summary["rows_loaded"], 3)


if __name__ == "__main__":
    unittest.main()
