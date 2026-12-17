import logging
from typing import Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.spark_utils import get_spark

logger = logging.getLogger(__name__)


class QuarantineEngine:
    def split_valid_and_quarantine(
        self,
        df: DataFrame,
        ingest_job_id: str = "local-run",
    ) -> Tuple[DataFrame, DataFrame]:
        """
        Evaluates the Bronze DataFrame against Silver data quality contracts.
        Returns (valid_df, quarantine_df).

        Failure rules:
        1. id is null or blank
        2. symbol or name is null or blank
        3. current_price is null or <= 0
        4. total_volume is null or < 0
        5. last_updated cannot be parsed as a valid timestamp
        """
        parsed_ts = F.expr("try_to_timestamp(last_updated)")

        raw_valid_condition = (
            F.col("id").isNotNull() & (F.trim(F.col("id")) != "")
            & F.col("symbol").isNotNull() & (F.trim(F.col("symbol")) != "")
            & F.col("name").isNotNull() & (F.trim(F.col("name")) != "")
            & F.col("current_price").isNotNull() & (F.col("current_price") > 0)
            & F.col("total_volume").isNotNull() & (F.col("total_volume") >= 0)
            & parsed_ts.isNotNull()
        )

        # Coalesce prevents NULL evaluations from silently dropping rows from both branches
        valid_condition = F.coalesce(raw_valid_condition, F.lit(False))

        valid_df = df.filter(valid_condition)
        invalid_df = df.filter(~valid_condition)

        rejection_reason = (
            F.when(F.col("id").isNull() | (F.trim(F.col("id")) == ""), "MISSING_COIN_ID")
            .when(
                F.col("symbol").isNull() | (F.trim(F.col("symbol")) == "")
                | F.col("name").isNull() | (F.trim(F.col("name")) == ""),
                "MISSING_SYMBOL_OR_NAME",
            )
            .when(F.col("current_price").isNull() | (F.col("current_price") <= 0), "INVALID_PRICE")
            .when(F.col("total_volume").isNull() | (F.col("total_volume") < 0), "INVALID_VOLUME")
            .when(parsed_ts.isNull(), "UNPARSEABLE_TIMESTAMP")
            .otherwise("UNKNOWN_REASON")
        )

        quarantine_df = invalid_df.select(
            F.to_json(F.struct(*df.columns)).alias("raw_payload"),
            rejection_reason.alias("rejection_reason"),
            F.current_timestamp().alias("failed_at"),
            F.lit(ingest_job_id).alias("_ingest_job_id"),
        )

        return valid_df, quarantine_df


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    spark = get_spark("Quarantine-Test")

    mock_data = [
        ("bitcoin", "btc", "Bitcoin", 84000.0, 1000000.0, "2026-10-02T18:00:00.000Z"),   # Valid
        (None, "eth", "Ethereum", 2600.0, 500000.0, "2026-10-02T18:00:00.000Z"),        # Invalid: Null ID
        ("ethereum", "eth", "Ethereum", -150.0, 80000.0, "2026-10-02T18:00:00.000Z"),   # Invalid: Negative Price
        ("solana", "sol", "Solana", 120.0, -10.0, "2026-10-02T18:00:00.000Z"),          # Invalid: Negative Volume
        ("cardano", "ada", "Cardano", 0.45, 10000.0, "not-a-timestamp"),                # Invalid: Bad Timestamp
        ("dogecoin", "doge", "Dogecoin", 0.15, 0.0, "2026-10-02T18:00:00.000Z"),        # Valid: Volume == 0 allowed
    ]
    columns = ["id", "symbol", "name", "current_price", "total_volume", "last_updated"]
    test_df = spark.createDataFrame(mock_data, columns)

    logger.info("--- INCOMING BRONZE DATA ---")
    test_df.show(truncate=False)

    engine = QuarantineEngine()
    valid_df, quarantine_df = engine.split_valid_and_quarantine(test_df, ingest_job_id="test-job-001")

    logger.info("--- VALID RECORDS (Heading to Silver) ---")
    valid_df.show(truncate=False)

    logger.info("--- QUARANTINED RECORDS (Heading to Audit) ---")
    quarantine_df.show(truncate=False)
