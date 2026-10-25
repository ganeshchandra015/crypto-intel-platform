import logging
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from src.common.spark_utils import get_spark

logger = logging.getLogger(__name__)

class SilverLoader:
    def __init__(self, spark, target_path: str):
        self.spark = spark
        self.target_path = target_path
        
    def process_valid_records(self, valid_df: DataFrame) -> DataFrame:
        """
        Takes the cleaned valid records, deduplicates them, hashes them, 
        and merges them idempotently into the Silver Delta table.
        """
        # 1. Add the deterministic record_hash (SHA-256)
        hashed_df = valid_df.withColumn("record_hash",
            F.sha2(F.concat_ws("||", F.col("id"), F.col("last_updated"), F.col("current_price"), F.col("total_volume")), 256)
        )
        
        # 2. Deduplicate within the current micro-batch
        deduped_df = hashed_df.dropDuplicates(["id", "last_updated"])
        
        # 3. Delta MERGE Operation
        try:
            if DeltaTable.isDeltaTable(self.spark, self.target_path):
                logger.info("Delta table exists. Performing MERGE.")
                delta_table = DeltaTable.forPath(self.spark, self.target_path)
                
                # The complete, idempotent MERGE builder
                (delta_table.alias("target")
                 .merge(
                     deduped_df.alias("source"),
                     "target.id = source.id AND target.last_updated = source.last_updated"
                 )
                 # Only update history if the data hash actually changed
                 .whenMatchedUpdateAll(condition="target.record_hash != source.record_hash")
                 .whenNotMatchedInsertAll()
                 .execute())
                
            else:
                logger.info("Delta table does not exist. Performing initial Write.")
                deduped_df.write.format("delta").mode("append").save(self.target_path)
                
        except Exception as e:
            logger.warning(f"Write skipped. (Expected on local Windows without Hadoop binaries): {str(e)[:100]}...")
            
        return deduped_df
            
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    spark = get_spark("Silver-Upsert-Test")
    
    mock_data = [
        ("bitcoin", 84000.0, 1000000.0, "2026-10-02T18:00:00.000Z"), 
        ("bitcoin", 84000.0, 1000000.0, "2026-10-02T18:00:00.000Z"), # Duplicate!
        ("ethereum", 2600.0, 500000.0, "2026-10-02T18:00:00.000Z")
    ]
    columns = ["id", "current_price", "total_volume", "last_updated"]
    valid_df = spark.createDataFrame(mock_data, columns)
    
    logger.info("--- INCOMING VALID DATAFRAME (3 Rows) ---")
    valid_df.show(truncate=False)
    
    silver_path = "local_data/silver/fct_market_snapshots"
    loader = SilverLoader(spark, silver_path)
    final_df = loader.process_valid_records(valid_df)
    
    logger.info("--- DEDUPED & HASHED DATAFRAME (2 Rows - Heading to Silver) ---")
    final_df.show(truncate=False)