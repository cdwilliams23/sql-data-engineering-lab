import sys
import unittest
from pathlib import Path
import tempfile

from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "financial-pipeline" / "src"))

import silver_transactions as silver
from datetime import date
from pyspark.sql.types import StringType, StructType, StructField, DateType

class TestSilverTransactions(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SilverTransactionTests")
            .master("local[*]")
            .getOrCreate()
        )

        schema = StructType([
            StructField("TransactionId", StringType(), True),
            StructField("AccountId", StringType(), True),
            StructField("CreatedDate", StringType(), True),
            StructField("Amount", StringType(), True),
            StructField("Currency", StringType(), True),
            StructField("TransactionType", StringType(), True),
            StructField("BatchDate", DateType(), True)
        ])

        records = [
            ("T001", "A100", "2026-08-20", "100.00", "JMD", "Deposit", date(2026, 9, 1)),
            ("T002", "A101", "2026-08-21", " ", "JMD", "Deposit", date(2026, 9, 1)),
            ("T003", "A102", "2026-08-22", "-50.00", "JMD", "Withdrawal", date(2026, 9, 1)),
            ("T003", "A102", "2026-08-22", "-60.00", "JMD", "Withdrawal", date(2026, 9, 1)),
            ("T005", "A100", "2026-08-23", "-100.00", "JMD", "Withdrawal", date(2026, 9, 1)),
            ("T006", "A103", "BadDate", "-300.00", "JMD", "", date(2026, 9, 1)),
            ("T007", "A999", "2026-08-27", "75.00", "JMD", "Deposit", date(2026, 9, 1)),
            ("T008", "A104", "9999-12-31", "500.00", "JMD", "Deposit", date(2026, 9, 1)),
            ("T009", "A101", "2026-09-01", "-200.00", "JMD", "Deposit", date(2026, 9, 1)),
            ("T010", "A105", "2026-09-01", "250.00", "JMD", "Deposit", date(2026, 9, 1))
        ]

        bronze_df = cls.spark.createDataFrame(records, schema=schema)

        cls.silver_df = silver.transform_silver_transactions(bronze_df)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_silver_accepted_rejected_counts(self):

        accepted_df, rejected_df = silver.split_silver_transactions(self.silver_df)

        self.assertEqual(accepted_df.count(), 3)
        self.assertEqual(rejected_df.count(), 7)

    def test_duplicate_transaction_rejection(self):

        duplicate_transactions = (
            self.silver_df
            .filter(self.silver_df["TransactionId"] == "T003")
            .collect()
        )
        self.assertEqual(len(duplicate_transactions), 2)

        for transaction in duplicate_transactions:
            reasons = transaction["RejectionReasons"]
            self.assertIn("DUPLICATE_TRANSACTION_ID", reasons)
            self.assertFalse(transaction["IsValidRecord"])

    def test_null_validation_flag_is_not_lost(self):
        test_data = [
            ("T001", True),
            ("T002", False),
            ("T003", None),
        ]
        columns = ["TransactionId", "IsValidRecord"]

        test_df = self.spark.createDataFrame(test_data, schema=columns)

        accepted_df, rejected_df = silver.split_silver_transactions(test_df)

        self.assertEqual(accepted_df.count(), 1)
        self.assertEqual(rejected_df.count(), 2)

        rejected_ids = [
            row["TransactionId"]
            for row in rejected_df.collect()
        ]

        self.assertIn("T003", rejected_ids)

    def test_null_batch_date_is_invalid(self):

        schema = StructType([
            StructField("CreatedDate", DateType(), True),
            StructField("BatchDate", DateType(), True)
        ])
        test_data = [
            (date(2026, 8, 20), None)
        ]

        test_df = self.spark.createDataFrame(test_data,schema = schema)

        validated_dates_df = silver.validate_transaction_dates(test_df)

        rows = validated_dates_df.collect()

        self.assertEqual(len(rows), 1)
        self.assertIs(rows[0]["IsValidDate"], False)

    def test_null_batch_date_produces_rejection_reason(self):
        schema = StructType([
                    StructField("TransactionId", StringType(), True),
                    StructField("AccountId", StringType(), True),
                    StructField("CreatedDate", StringType(), True),
                    StructField("Amount", StringType(), True),
                    StructField("Currency", StringType(), True),
                    StructField("TransactionType", StringType(), True),
                    StructField("BatchDate", DateType(), True)
                    ])
        test_data = [
            ("T100", "A100", "2026-08-20", "100.00", "JMD", "Deposit", None)
        ]

        test_df = self.spark.createDataFrame(test_data, schema = schema)

        silver_df = silver.transform_silver_transactions(test_df)

        accepted_df, rejected_df = silver.split_silver_transactions(silver_df)

        self.assertEqual(accepted_df.count(), 0)
        self.assertEqual(rejected_df.count(), 1)

        rows = rejected_df.collect()
        self.assertEqual(len(rows), 1)
        self.assertIs(rows[0]["IsValidDate"], False)
        self.assertIs(rows[0]["IsValidRecord"], False)
        self.assertIn("INVALID_DATE", rows[0]["RejectionReasons"])


    def test_duplicate_transaction_id_validation(self):
        schema = StructType([
                    StructField("TransactionId", StringType(), True)

                ])
        test_data = [
            ("T100",),
            ("T100",),
            ("T101",)
        ]

        test_df = self.spark.createDataFrame(test_data, schema)

        validated_ids = silver.validate_transaction_ids(test_df)

        rows = validated_ids.collect()

        self.assertEqual(len(rows),3)



        for row in rows:
            if row["TransactionId"] == "T100":
                expected_count = 2
                expected_unique = False
            else:
                expected_count = 1
                expected_unique = True

            self.assertEqual(row["TransactionIdCount"], expected_count)
            self.assertIs(row["IsUniqueTransactionId"], expected_unique)

    def test_normalized_transaction_ids_detect_duplicates(self):
        schema = StructType([
                            StructField("TransactionId", StringType(), True)

                        ])
        test_data = [
            ("T100",),
            (" T100 ",),
            ("T101",)
        ]

        test_df = self.spark.createDataFrame(test_data, schema = schema)
        normalized_df = silver.normalize_transaction_ids(test_df)
        validated_df = silver.validate_transaction_ids(normalized_df)


        rows = validated_df.collect()

        self.assertEqual(len(rows), 3)

        for row in rows:
                    if row["TransactionId"] == "T100":
                        expected_count = 2
                        expected_unique = False
                    else:
                        self.assertEqual(row["TransactionId"], "T101")
                        expected_count = 1
                        expected_unique = True

                    self.assertEqual(row["TransactionIdCount"], expected_count)
                    self.assertIs(row["IsUniqueTransactionId"], expected_unique)

    def test_rejects_excess_amount_precision(self):

        schema = StructType([
            StructField("TransactionId", StringType(), True),
            StructField("CreatedDate", StringType(), True),
            StructField("Amount", StringType(), True),
            StructField("TransactionType", StringType(), True),
            StructField("BatchDate", DateType(), True),
            StructField("Currency", StringType(), True)
        ])
        test_data = [(
            "T100",           # TransactionId
            "2026-08-20",     # CreatedDate
            "100.005",        # Amount
            "Deposit",        # TransactionType
            date(2026, 9, 1),  # BatchDate
            "JMD"             # Currency
        )]

        test_df = self.spark.createDataFrame(test_data, schema=schema)

        silver_df = silver.transform_silver_transactions(test_df)

        rows = silver_df.collect()
        self.assertEqual(len(rows), 1)
        self.assertIs(rows[0]["IsValidAmount"], False)
        self.assertIn("INVALID_AMOUNT", rows[0]["RejectionReasons"])

    def test_amount_precision_boundaries(self):
        schema = StructType([
            StructField("TransactionId", StringType(), True),
            StructField("CreatedDate", StringType(), True),
            StructField("Amount", StringType(), True),
            StructField("TransactionType", StringType(), True),
            StructField("BatchDate", DateType(), True),
            StructField("Currency", StringType(), True)
        ])
        test_data = [
            ("T101", "2026-08-20", "100", "Deposit", date(2026, 9, 1), "JMD"),
            ("T102", "2026-08-21", "100.0", "Deposit", date(2026, 9, 1), "JMD"),
            ("T103", "2026-08-22", "100.00", "Deposit", date(2026, 9, 1), "JMD"),
            ("T104", "2026-08-23", "100.000", "Deposit", date(2026, 9, 1), "JMD"),
            ("T105", "2026-08-24", "0.01", "Deposit", date(2026, 9, 1), "JMD"),
            ("T106", "2026-08-25", "0.00", "Deposit", date(2026, 9, 1), "JMD")
        ]

        test_df = self.spark.createDataFrame(test_data, schema = schema)
        silver_df = silver.transform_silver_transactions(test_df)

        test_cases = {
            "100": True,
            "100.0": True,
            "100.00": True,
            "100.000": False,
            "0.01": True,
            "0.00": False
        }

        rows = silver_df.collect()
        self.assertEqual(len(rows), len(test_cases))

        for row in rows:
            row_amount = row["RawAmount"]

            self.assertIs(
                row["IsValidAmount"],
                test_cases[row_amount],
                f"Unexpected validation result for amount {row_amount}"
            )

    def test_silver_batch_persistence(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_root = Path(temp_dir)

            accepted_df, rejected_df = silver.split_silver_transactions(self.silver_df)
            batch_date = date(2026, 9, 1)

            # Write for the Sept 1 Batch
            silver.write_silver_batch(
                accepted_df,
                rejected_df,
                batch_date,
                output_root
            )

            accepted_path = output_root / f"BatchDate={batch_date.isoformat()}" / "accepted"
            rejected_path = output_root / f"BatchDate={batch_date.isoformat()}" / "rejected"

            persisted_accepted_df = self.spark.read.parquet(str(accepted_path))
            self.assertEqual(persisted_accepted_df.count(), accepted_df.count())

            persisted_rejected_df = self.spark.read.parquet(str(rejected_path))
            self.assertEqual(persisted_rejected_df.count(), rejected_df.count())

            #verify that accepted transaction IDs survive the Parquet write/read cycle
            expected_ids = {
                row.TransactionId
                for row in accepted_df.select("TransactionId").collect()
            }

            persisted_ids = {
                row.TransactionId
                for row in persisted_accepted_df.select("TransactionId").collect()
            }

            self.assertEqual(persisted_ids, expected_ids)

            # Rerun September 1 to verify overwrite does not accumulate rows
            silver.write_silver_batch(
                            accepted_df,
                            rejected_df,
                            batch_date,
                            output_root
                        )

            second_accepted_df = self.spark.read.parquet(str(accepted_path))
            self.assertEqual(second_accepted_df.count(), accepted_df.count())

            second_rejected_df = self.spark.read.parquet(str(rejected_path))
            self.assertEqual(second_rejected_df.count(), rejected_df.count())

            second_batch_date = date(2026, 9, 2)

            # Write for the Sept 2 Batch
            silver.write_silver_batch(
                                        accepted_df,
                                        rejected_df,
                                        second_batch_date,
                                        output_root
                                    )

            # Read Sept 1 files
            accepted_after_second_batch_df = self.spark.read.parquet(str(accepted_path))
            self.assertEqual(accepted_after_second_batch_df.count(), accepted_df.count())

            rejected_after_second_batch_df = self.spark.read.parquet(str(rejected_path))
            self.assertEqual(rejected_after_second_batch_df.count(), rejected_df.count())

            # Verify Sept 2 accepted and rejected paths
            second_batch_accepted_path = output_root / f"BatchDate={second_batch_date.isoformat()}" / "accepted"
            second_batch_rejected_path = output_root / f"BatchDate={second_batch_date.isoformat()}" / "rejected"

            second_batch_accepted_df = self.spark.read.parquet(str(second_batch_accepted_path))
            self.assertEqual(second_batch_accepted_df.count(), accepted_df.count())

            second_batch_rejected_df = self.spark.read.parquet(str(second_batch_rejected_path))
            self.assertEqual(second_batch_rejected_df.count(), rejected_df.count())

            # Reprocess September 1
            silver.write_silver_batch(
                                        accepted_df,
                                        rejected_df,
                                        batch_date,
                                        output_root
                                    )

            # Verify September 2 remains intact
            second_batch_accepted_after_rerun_df = self.spark.read.parquet(str(second_batch_accepted_path))
            self.assertEqual(second_batch_accepted_after_rerun_df.count(), accepted_df.count())

            second_batch_rejected_after_rerun_df = self.spark.read.parquet(str(second_batch_rejected_path))
            self.assertEqual(second_batch_rejected_after_rerun_df.count(), rejected_df.count())

    def test_currency_normalization_and_validation(self):
        schema = StructType([
                    StructField("TransactionId", StringType(), True),
                    StructField("CreatedDate", StringType(), True),
                    StructField("Amount", StringType(), True),
                    StructField("TransactionType", StringType(), True),
                    StructField("BatchDate", DateType(), True),
                    StructField("Currency", StringType(), True)
                ])
        test_data = [
                    ("T101", "2026-08-20", "100", "Deposit", date(2026, 9, 1), " jmd "),
                    ("T102", "2026-08-21", "100.0", "Deposit", date(2026, 9, 1), "jmd"),
                    ("T103", "2026-08-22", "100.00", "Deposit", date(2026, 9, 1), "USD"),
                    ("T104", "2026-08-23", "100.00", "Deposit", date(2026, 9, 1), None),
                ]
        test_df = self.spark.createDataFrame(test_data, schema = schema)
        silver_df = silver.transform_silver_transactions(test_df)

        test_cases = {
                    "T101": True,
                    "T102": True,
                    "T103": False,
                    "T104": False,
                    }

        expected_currencies = {
                "T101": "JMD",
                "T102": "JMD",
                "T103": "USD",
                "T104": None,
                }

        rows = silver_df.collect()
        self.assertEqual(len(rows), len(test_cases))

        for row in rows:
            row_transaction_id = row["TransactionId"]

            self.assertIs(
                row["IsValidCurrency"],
                test_cases[row_transaction_id],
                f"Unexpected validation result for TransactionId {row_transaction_id}"
            )

            self.assertEqual(
                row["Currency"],
                expected_currencies[row_transaction_id]
            )

            if test_cases[row_transaction_id]:
                self.assertNotIn("INVALID_CURRENCY", row["RejectionReasons"])
            else:
                self.assertIn("INVALID_CURRENCY", row["RejectionReasons"])
