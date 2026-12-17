import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.common.spark_utils import get_spark, is_databricks

logger = logging.getLogger(__name__)


class SilverLoader:
    def __init__(
        self,
        spark: SparkSession,
        target_table: str = "crypto_intel_dev.silver.fct_market_snapshots",
        quarantine_table: str = "crypto_intel_dev.silver.quarantine_market_snapshots",
    ):
        self.spark = spark
        self.target_table = target_table
        self.quarantine_table = quarantine_table

    def conform_and_deduplicate(
        self,
        valid_df: DataFrame,
        ingest_job_id: str = "local-run",
    ) -> DataFrame:
        """
        Conforms valid Bronze records to the Silver contract schema, computes the
        deterministic SHA-256 record_hash, and deduplicates on (coin_id, market_timestamp)
        keeping the most recently ingested row.
        """
        df = valid_df
        if "_ingested_at" not in df.columns:
            df = df.withColumn("_ingested_at", F.current_timestamp())

        conformed_df = df.select(
            F.trim(F.col("id")).cast("string").alias("coin_id"),
            F.upper(F.trim(F.col("symbol"))).cast("string").alias("symbol"),
            F.trim(F.col("name")).cast("string").alias("name"),
            F.expr("try_to_timestamp(last_updated)").alias("market_timestamp"),
            F.col("current_price").cast("decimal(18, 8)").alias("current_price"),
            F.col("market_cap").cast("decimal(24, 2)").alias("market_cap"),
            F.col("total_volume").cast("decimal(24, 2)").alias("total_volume"),
            F.col("price_change_24h").cast("decimal(18, 8)").alias("price_change_24h"),
            F.col("market_cap_rank").cast("int").alias("market_cap_rank"),
            F.lit(ingest_job_id).cast("string").alias("_ingest_job_id"),
            F.col("_ingested_at").cast("timestamp").alias("_ingested_at"),
        )

        # Deterministic SHA-256 hash over business key + mutable financial attributes
        hashed_df = conformed_df.withColumn(
            "record_hash",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.col("coin_id"),
                    F.date_format(F.col("market_timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
                    F.col("current_price").cast("string"),
                    F.col("total_volume").cast("string"),
                ),
                256,
            ),
        )

        # Deterministic deduplication: keep the latest ingested snapshot per business key
        window_spec = Window.partitionBy("coin_id", "market_timestamp").orderBy(
            F.col("_ingested_at").desc()
        )
        deduped_df = (
            hashed_df.withColumn("_rn", F.row_number().over(window_spec))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

        # Final column order aligned with Silver data contract
        return deduped_df.select(
            "coin_id",
            "symbol",
            "name",
            "market_timestamp",
            "current_price",
            "market_cap",
            "total_volume",
            "price_change_24h",
            "market_cap_rank",
            "record_hash",
            "_ingest_job_id",
            "_ingested_at",
        )

    def process_valid_records(
        self,
        valid_df: DataFrame,
        ingest_job_id: str = "local-run",
    ) -> DataFrame:
        """
        Conforms, hashes, deduplicates, and idempotently merges valid records
        into the Unity Catalog Silver Delta table.
        """
        deduped_df = self.conform_and_deduplicate(valid_df, ingest_job_id=ingest_job_id)

        if not is_databricks():
            logger.info(
                f"Local environment detected: skipping Unity Catalog MERGE into {self.target_table}."
            )
            return deduped_df

        # Cloud execution: never swallow Delta or Unity Catalog exceptions
        if self.spark.catalog.tableExists(self.target_table):
            logger.info(f"Table {self.target_table} exists. Performing idempotent Delta MERGE.")
            delta_table = DeltaTable.forName(self.spark, self.target_table)

            (
                delta_table.alias("target")
                .merge(
                    deduped_df.alias("source"),
                    "target.coin_id = source.coin_id AND target.market_timestamp = source.market_timestamp",
                )
                .whenMatchedUpdateAll(condition="target.record_hash <> source.record_hash")
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            logger.info(f"Table {self.target_table} does not exist. Performing initial Delta write.")
            deduped_df.write.format("delta").mode("append").saveAsTable(self.target_table)

        return deduped_df

    def write_quarantine(self, quarantine_df: DataFrame) -> None:
        """Appends rejected records to the Unity Catalog Silver Quarantine table."""
        if not is_databricks():
            logger.info(
                f"Local environment detected: skipping Unity Catalog write to {self.quarantine_table}."
            )
            return

        if quarantine_df.isEmpty():
            logger.info("No quarantined records in this batch.")
            return

        logger.warning(f"Writing rejected records to {self.quarantine_table}.")
        quarantine_df.write.format("delta").mode("append").saveAsTable(self.quarantine_table)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    spark = get_spark("Silver-Upsert-Test")

    mock_data = [
        ("bitcoin", "btc", "Bitcoin", 84000.0, 1687900376897.0, 1000000.0, 221.67, 1, "2026-10-02T18:00:00.000Z"),
        ("bitcoin", "btc", "Bitcoin", 84000.0, 1687900376897.0, 1000000.0, 221.67, 1, "2026-10-02T18:00:00.000Z"),  # Duplicate
        ("ethereum", "eth", "Ethereum", 2600.0, 328341695738.0, 500000.0, -1.51, 2, "2026-10-02T18:00:00.000Z"),
    ]
    columns = [
        "id", "symbol", "name", "current_price", "market_cap",
        "total_volume", "price_change_24h", "market_cap_rank", "last_updated",
    ]
    valid_df = spark.createDataFrame(mock_data, columns)

    logger.info("--- INCOMING VALID DATAFRAME (3 Rows) ---")
    valid_df.show(truncate=False)

    loader = SilverLoader(spark)
    final_df = loader.process_valid_records(valid_df, ingest_job_id="test-job-001")

    logger.info("--- CONFORMED, DEDUPED & HASHED SILVER DATAFRAME (2 Rows) ---")
    final_df.printSchema()
    final_df.show(truncate=False)
