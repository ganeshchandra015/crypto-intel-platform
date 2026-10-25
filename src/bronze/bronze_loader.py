import os
import logging
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
from pyspark.sql import functions as F
from delta import configure_spark_with_delta_pip

# --- THE WINDOWS NETWORKING FIX ---
# Force IPv4 localhost and remove global Spark paths
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
if "SPARK_HOME" in os.environ:
    del os.environ["SPARK_HOME"]

logger = logging.getLogger(__name__)

def get_local_spark() -> SparkSession:
    """Initializes a local Spark session with Delta Lake capabilities."""
    builder = (SparkSession.builder 
        .appName("CryptoIntel-Local") 
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") 
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") 
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        # --- THE RACE CONDITION FIX ---
        # Use single-threaded 'local' instead of multi-threaded 'local[*]' on Windows
        .master("local"))
    
    return configure_spark_with_delta_pip(builder).getOrCreate()

class BronzeLoader:
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.raw_schema = self._get_raw_schema()

    def _get_raw_schema(self) -> StructType:
        """Explicit schema definition for CoinGecko API."""
        return StructType([
            StructField("id", StringType(), True),
            StructField("symbol", StringType(), True),
            StructField("name", StringType(), True),
            StructField("current_price", DoubleType(), True),
            StructField("market_cap", LongType(), True),
            StructField("total_volume", LongType(), True),
            StructField("price_change_24h", DoubleType(), True),
            StructField("market_cap_rank", LongType(), True),
            StructField("last_updated", StringType(), True)
        ])

    def load_raw_to_dataframe(self, raw_uris: list) -> "pyspark.sql.DataFrame":
        """Reads JSON using the explicit schema and adds lineage."""
        df = (self.spark.read
              # --- THE JSON FORMAT FIX ---
              .option("multiLine", "true")
              .schema(self.raw_schema)
              .json(raw_uris))
        
        # Add metadata columns for auditability
        df = df.withColumn("_ingested_at", F.current_timestamp())
        df = df.withColumn("_source_file", F.input_file_name())
        
        return df

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    spark = get_local_spark()
    
    # Use Python to recursively find all payload.json files
    base_raw_path = Path("local_data/raw/source=coingecko")
    payload_files = list(base_raw_path.rglob("payload.json"))
    
    if not payload_files:
        logger.error(f"No payload.json files found in {base_raw_path.absolute()}")
        exit(1)
        
    # Convert Paths to plain strings and enforce forward slashes for PySpark
    exact_file_uris = [p.absolute().as_posix() for p in payload_files]
    logger.info(f"Passing {len(exact_file_uris)} exact file paths to PySpark.")
    
    loader = BronzeLoader(spark)
    bronze_df = loader.load_raw_to_dataframe(exact_file_uris)
    
    print("\n--- SCHEMA ENFORCED ---")
    bronze_df.printSchema()
    
    print("\n--- BRONZE DATAFRAME PREVIEW ---")
    bronze_df.show(5, truncate=False)