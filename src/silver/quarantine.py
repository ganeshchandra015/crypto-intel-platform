import logging
from typing import Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.spark_utils import is_databricks

logger = logging.getLogger(__name__)


class QuarantineEngine:
    """
    Data quality gate (ADR-003) that routes malformed Bronze rows to a quarantine
    table with rejection reasons rather than failing the entire batch.
    Optional columns (ath_*, market_cap_change_*, roi, etc.) are intentionally
    excluded from mandatory checks so valid newly listed tokens pass through.
    """

    def split_valid_and_quarantine(
        self,
        bronze_df: DataFrame,
        ingest_job_id: str = "local-run",
    ) -> Tuple[DataFrame, DataFrame]:
        bronze_cols = bronze_df.columns

        has_valid_id = F.col("id").isNotNull() & (F.trim(F.col("id")) != "")
        has_valid_symbol = F.col("symbol").isNotNull() & (F.trim(F.col("symbol")) != "")
        has_valid_name = F.col("name").isNotNull() & (F.trim(F.col("name")) != "")
        has_valid_price = (
            F.col("current_price").isNotNull()
            & ~F.isnan(F.col("current_price"))
            & (F.col("current_price") > 0)
        )
        # Allow zero volume for tokenized money-market funds (e.g. usyc, buidl, eursafo)
        has_valid_volume = (
            F.col("total_volume").isNotNull()
            & ~F.isnan(F.col("total_volume"))
            & (F.col("total_volume") >= 0)
        )
        has_valid_timestamp = F.try_to_timestamp(F.col("last_updated")).isNotNull()

        # Coalesce guards against SQL 3-valued logic (~NULL dropping rows from both branches)
        is_valid = F.coalesce(
            has_valid_id
            & has_valid_symbol
            & has_valid_name
            & has_valid_price
            & has_valid_volume
            & has_valid_timestamp,
            F.lit(False),
        )

        # Collect every failing rule into one semicolon-separated reason string
        rejection_reason = F.concat_ws(
            "; ",
            F.when(~F.coalesce(has_valid_id, F.lit(False)), F.lit("MISSING_OR_BLANK_ID")),
            F.when(~F.coalesce(has_valid_symbol, F.lit(False)), F.lit("MISSING_OR_BLANK_SYMBOL")),
            F.when(~F.coalesce(has_valid_name, F.lit(False)), F.lit("MISSING_OR_BLANK_NAME")),
            F.when(~F.coalesce(has_valid_price, F.lit(False)), F.lit("INVALID_CURRENT_PRICE")),
            F.when(~F.coalesce(has_valid_volume, F.lit(False)), F.lit("INVALID_TOTAL_VOLUME")),
            F.when(~F.coalesce(has_valid_timestamp, F.lit(False)), F.lit("INVALID_LAST_UPDATED_TIMESTAMP")),
        )

        tagged_df = (
            bronze_df
            .withColumn("_is_valid", is_valid)
            .withColumn("_rejection_reason", rejection_reason)
        )

        valid_df = (
            tagged_df
            .filter(F.col("_is_valid"))
            .drop("_is_valid", "_rejection_reason")
        )

        quarantine_df = (
            tagged_df
            .filter(~F.col("_is_valid"))
            .select(
                F.to_json(F.struct(*[F.col(c) for c in bronze_cols])).alias("raw_payload"),
                F.col("_rejection_reason").alias("rejection_reason"),
                F.current_timestamp().alias("failed_at"),
                F.lit(ingest_job_id).cast("string").alias("_ingest_job_id"),
            )
        )

        return valid_df, quarantine_df

    def write_quarantine_table(
        self,
        quarantine_df: DataFrame,
        target_table: str = "crypto_intel_dev.silver.quarantine_market_snapshots",
    ) -> None:
        """Appends rejected rows to the Unity Catalog quarantine Delta table."""
        if not is_databricks():
            logger.info(f"Local environment detected: skipping Unity Catalog write to {target_table}.")
            return

        if quarantine_df.isEmpty():
            logger.info("No quarantined records in this batch; skipping quarantine table write.")
            return

        logger.warning(f"Appending quarantined records to {target_table}.")
        (
            quarantine_df.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(target_table)
        )
