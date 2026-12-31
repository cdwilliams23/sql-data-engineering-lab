import sys
import unittest
from pathlib import Path
import tempfile

from pyspark.sql import SparkSession
from decimal import Decimal
from pyspark.sql.types import DecimalType


PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "financial-pipeline" / "src"))

import gold_transactions as gold
from datetime import date
from pyspark.sql.types import LongType, StringType, StructType, StructField, DateType

class TestGoldTransactions(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("GoldTransactionTests")
            .master("local[*]")
            .getOrCreate()
        )

        schema = StructType([
            StructField("CreatedDate", DateType(), True),
            StructField("Currency", StringType(), True),
            StructField("TransactionType", StringType(), True),
            StructField("Amount", DecimalType(18,2), True),
        ])

        records = [
            (date(2026, 9, 1), "JMD", "Deposit", Decimal("100.00")),
            (date(2026, 9, 1), "JMD", "Deposit", Decimal("250.50")),
            (date(2026, 9, 1), "JMD", "Withdrawal", Decimal("75.00")),
            (date(2026, 9, 2), "JMD", "Deposit", Decimal("200.00")),

        ]

        cls.accepted_df = cls.spark.createDataFrame(records, schema=schema)

    def test_daily_transaction_summary(self):
        summary_df = gold.build_daily_transaction_summary(
            self.accepted_df
        )

        rows = summary_df.collect()

        expected_results = {
            (date(2026, 9, 1), "JMD", "Deposit"): (2, Decimal("350.50")),
            (date(2026, 9, 1), "JMD", "Withdrawal"): (1, Decimal("75.00")),
            (date(2026, 9, 2), "JMD", "Deposit"): (1, Decimal("200.00")),
        }

        self.assertEqual(len(rows), len(expected_results), "Unexpected number of aggregated rows.")

        actual_results = {}

        for row in rows:
            key = (
                row.CreatedDate,
                row.Currency,
                row.TransactionType
            )
            actual_results[key] = (row.TransactionCount, row.TotalAmount)

        self.assertEqual(actual_results, expected_results)

    def test_currency_isolation(self):
        schema = self.accepted_df.schema

        records = [
            (date(2026, 9,1), "JMD", "Deposit", Decimal("100.00")),
            (date(2026, 9,1), "JMD", "Deposit", Decimal("250.50")),
            (date(2026, 9,1), "USD", "Deposit", Decimal("50.00")),
        ]

        test_df = self.spark.createDataFrame(records, schema=schema)
        summary_df = gold.build_daily_transaction_summary(
                    test_df
                )

        rows = summary_df.collect()

        expected_results = {
                    (date(2026, 9, 1), "JMD", "Deposit"): (2, Decimal("350.50")),
                    (date(2026, 9, 1), "USD", "Deposit"): (1, Decimal("50.00")),
                }

        actual_results = {}

        for row in rows:
            key = (
                row.CreatedDate,
                row.Currency,
                row.TransactionType
            )
            actual_results[key] = (row.TransactionCount, row.TotalAmount)

        self.assertEqual(actual_results, expected_results)

    def test_empty_input(self):
        test_df = self.accepted_df.limit(0)

        summary_df = gold.build_daily_transaction_summary(
                            test_df
                        )

        expected_results = 0
        actual_results = summary_df.count()

        self.assertEqual(actual_results, expected_results)



    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()