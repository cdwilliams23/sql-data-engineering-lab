from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def build_daily_transaction_summary(accepted_df: DataFrame) -> DataFrame:
    """Aggregate accepted Silver transactions into daily summaries."""

    daily_transactions_df = accepted_df.groupBy("CreatedDate","Currency","TransactionType").agg(
        F.count("*").alias("TransactionCount"),
        F.sum("Amount").alias("TotalAmount")
    )

    return daily_transactions_df