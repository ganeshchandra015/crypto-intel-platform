import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, LongType, StringType

from src.common.spark_utils import is_databricks

logger = logging.getLogger(__name__)


class SilverLoader:
    HASH_COLUMNS = [
        "symbol",
        "name",
        "current_price",
        "market_cap",
        "total_volume",
        "market_cap_rank",
        "price_change_24h",
        "market_cap_change_24h",
        "market_cap_change_percentage_24h",
        "ath",
        "ath_change_percentage",
        "ath_date",
        "last_updated",
    ]

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def conform_and_deduplicate(
        self,
        valid_df: DataFrame,
        ingest_job_id: str = "local-run",
    ) -> DataFrame:
        """
        Casts validated Bronze rows to the Silver contract, parses ingest_date from
        _source_file, computes a null-safe SHA-256 change-detection hash (ADR-002),
        and deduplicates to daily grain (coin_id, snapshot_date).

        Note: expects spark.sql.session.timeZone = 'UTC' (set by get_spark() / cluster defaults)
        so to_date(last_updated) maps consistently to UTC dates.
        """
        last_updated_ts = F.try_to_timestamp(F.col("last_updated"))
        ath_date_ts = F.try_to_timestamp(F.col("ath_date"))

        # regexp_extract returns "" on no match; convert "" to NULL before parsing
        ingest_date_raw = F.regexp_extract(
            F.col("_source_file"),
            r"ingest_date=(\d{4}-\d{2}-\d{2})",
            1,
        )
        ingest_date_col = F.to_date(
            F.try_to_timestamp(
                F.when(ingest_date_raw != "", ingest_date_raw),
                F.lit("yyyy-MM-dd"),
            )
        )

        conformed_df = valid_df.select(
            F.trim(F.col("id")).alias("coin_id"),
            F.to_date(last_updated_ts).alias("snapshot_date"),
            last_updated_ts.alias("last_updated"),
            ingest_date_col.alias("ingest_date"),
            F.trim(F.col("symbol")).alias("symbol"),
            F.trim(F.col("name")).alias("name"),
            F.col("current_price").cast(DecimalType(38, 18)).alias("current_price"),
            F.col("market_cap").cast(DecimalType(38, 2)).alias("market_cap"),
            F.col("total_volume").cast(DecimalType(38, 2)).alias("total_volume"),
            F.col("market_cap_rank").cast(LongType()).alias("market_cap_rank"),
            F.col("price_change_24h").cast(DecimalType(38, 18)).alias("price_change_24h"),
            F.col("market_cap_change_24h").cast(DecimalType(38, 2)).alias("market_cap_change_24h"),
            F.col("market_cap_change_percentage_24h").cast(DecimalType(18, 6)).alias("market_cap_change_percentage_24h"),
            F.col("ath").cast(DecimalType(38, 18)).alias("ath"),
            F.col("ath_change_percentage").cast(DecimalType(18, 6)).alias("ath_change_percentage"),
            ath_date_ts.alias("ath_date"),
            F.lit(ingest_job_id).cast(StringType()).alias("_ingest_job_id"),
            F.col("_ingested_at"),
            F.col("_source_file"),
        )

        # Compute hash AFTER casting so canonical DECIMAL/TIMESTAMP strings avoid float noise.
        # Sentinel prevents concat_ws from dropping NULLs and shifting column positions.
        hash_inputs = [
            F.coalesce(F.col(col_name).cast("string"), F.lit("__NULL__"))
            for col_name in self.HASH_COLUMNS
        ]

        hashed_df = conformed_df.withColumn(
            "record_hash",
            F.sha2(F.concat_ws("||", *hash_inputs), 256),
        ).select(
            "coin_id",
            "snapshot_date",
            "last_updated",
            "ingest_date",
            "symbol",
            "name",
            "current_price",
            "market_cap",
            "total_volume",
            "market_cap_rank",
            "price_change_24h",
            "market_cap_change_24h",
            "market_cap_change_percentage_24h",
            "ath",
            "ath_change_percentage",
            "ath_date",
            "record_hash",
            "_ingest_job_id",
            "_ingested_at",
            "_source_file",
        )

        # Latest quote of the UTC day wins across retries/backfills
        dedup_window = Window.partitionBy("coin_id", "snapshot_date").orderBy(
            F.col("last_updated").desc_nulls_last(),
            F.col("_ingested_at").desc_nulls_last(),
        )

        return (
            hashed_df
            .withColumn("_rn", F.row_number().over(dedup_window))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

    def process_valid_records(
        self,
        valid_df: DataFrame,
        ingest_job_id: str,
        target_table: str = "crypto_intel_dev.silver.fct_market_snapshots",
    ) -> DataFrame:
        """
        Conforms, deduplicates, and idempotently MERGEs valid rows into Silver.
        Skips Unity Catalog writes when running outside Databricks.
        """
        silver_df = self.conform_and_deduplicate(valid_df, ingest_job_id=ingest_job_id)

        if not is_databricks():
            logger.info(f"Local environment detected: skipping Unity Catalog merge into {target_table}.")
            return silver_df

        if silver_df.isEmpty():
            logger.info("No valid Silver records in this batch; skipping merge.")
            return silver_df

        if not self.spark.catalog.tableExists(target_table):
            logger.info(f"Creating Silver table {target_table} on first load.")
            silver_df.write.format("delta").mode("append").saveAsTable(target_table)
            return silver_df

        from delta.tables import DeltaTable

        logger.info(f"Merging Silver batch into {target_table}.")
        target = DeltaTable.forName(self.spark, target_table)

        (
            target.alias("target")
            .merge(
                silver_df.alias("source"),
                "target.coin_id = source.coin_id AND target.snapshot_date = source.snapshot_date",
            )
            .withSchemaEvolution()
            .whenMatchedUpdateAll(
                condition="""
                    (target.last_updated IS NULL AND source.last_updated IS NOT NULL)
                    OR source.last_updated > target.last_updated
                    OR (
                        source.last_updated = target.last_updated
                        AND (
                            target.record_hash IS NULL
                            OR target.record_hash <> source.record_hash
                        )
                    )
                """
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        return silver_df
