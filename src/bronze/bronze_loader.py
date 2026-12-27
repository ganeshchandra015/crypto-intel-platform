import logging
from pathlib import Path
from typing import List, Union

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from src.common.spark_utils import get_spark, is_databricks

logger = logging.getLogger(__name__)


class BronzeLoader:
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.raw_schema = self._get_raw_schema()

    def _get_raw_schema(self) -> StructType:
        """
        Explicit schema contract covering all 26 incoming CoinGecko /coins/markets fields.
        Uses DoubleType for numeric financials so fractional API values are preserved
        and safely cast to DECIMAL in Silver, while keeping timestamp strings unparsed
        so malformed dates are caught in quarantine rather than silently nulled.
        """
        return StructType([
            StructField("id", StringType(), True),
            StructField("symbol", StringType(), True),
            StructField("name", StringType(), True),
            StructField("image", StringType(), True),
            StructField("current_price", DoubleType(), True),
            StructField("market_cap", DoubleType(), True),
            StructField("market_cap_rank", LongType(), True),
            StructField("fully_diluted_valuation", DoubleType(), True),
            StructField("total_volume", DoubleType(), True),
            StructField("high_24h", DoubleType(), True),
            StructField("low_24h", DoubleType(), True),
            StructField("price_change_24h", DoubleType(), True),
            StructField("price_change_percentage_24h", DoubleType(), True),
            StructField("market_cap_change_24h", DoubleType(), True),
            StructField("market_cap_change_percentage_24h", DoubleType(), True),
            StructField("circulating_supply", DoubleType(), True),
            StructField("total_supply", DoubleType(), True),
            StructField("max_supply", DoubleType(), True),
            StructField("ath", DoubleType(), True),
            StructField("ath_change_percentage", DoubleType(), True),
            StructField("ath_date", StringType(), True),
            StructField("atl", DoubleType(), True),
            StructField("atl_change_percentage", DoubleType(), True),
            StructField("atl_date", StringType(), True),
            StructField("roi", StructType([
                StructField("currency", StringType(), True),
                StructField("percentage", DoubleType(), True),
                StructField("times", DoubleType(), True),
            ]), True),
            StructField("last_updated", StringType(), True),
        ])

    def load_raw_to_dataframe(self, raw_path: Union[str, List[str]]) -> DataFrame:
        """
        Reads raw JSON payloads using the explicit schema and appends lineage metadata.
        Uses _metadata.file_path for Unity Catalog compatibility.
        """
        df = (
            self.spark.read
            .option("multiLine", "true")
            .schema(self.raw_schema)
            .json(raw_path)
        )

        return (
            df.withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source_file", F.col("_metadata.file_path"))
        )

    def write_bronze_table(
        self,
        bronze_df: DataFrame,
        target_table: str = "crypto_intel_dev.bronze.raw_market_snapshots",
    ) -> None:
        """Appends raw-shaped Bronze records to the Unity Catalog Delta table."""
        if not is_databricks():
            logger.info(f"Local environment detected: skipping Unity Catalog write to {target_table}.")
            return

        logger.info(f"Appending Bronze batch to {target_table}.")
        (
            bronze_df.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(target_table)
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    spark = get_spark("Bronze-Loader-Test")

    base_raw_path = Path("local_data/raw/source=coingecko")
    payload_files = list(base_raw_path.rglob("payload.json"))

    if not payload_files:
        logger.error(f"No payload.json files found in {base_raw_path.absolute()}")
        raise SystemExit(1)

    exact_file_paths = [p.absolute().as_posix() for p in payload_files]
    logger.info(f"Passing {len(exact_file_paths)} exact file paths to PySpark.")

    loader = BronzeLoader(spark)
    bronze_df = loader.load_raw_to_dataframe(exact_file_paths)

    print("\n--- SCHEMA ENFORCED ---")
    bronze_df.printSchema()

    print("\n--- BRONZE DATAFRAME PREVIEW ---")
    bronze_df.show(5, truncate=False)
