import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)

class QuarantineEngine:
    def split_valid_and_quarantine(self, df: DataFrame) -> tuple[DataFrame, DataFrame]:
        """
        Evaluates the dataframe against data quality rules.
        Returns (valid_df, quarantine_df).
        """
        
        # 1. Define the condition for a VALID record.
        valid_condition = (F.col("id").isNotNull()) & (F.col("current_price") > 0) & \
                            (F.col("current_price").isNotNull()) & (F.col("total_volume") >= 0) & \
                                (F.col("total_volume").isNotNull())
        
        # 2. Filter the incoming df for valid records
        # YOUR CODE HERE
        valid_df = df.filter(valid_condition)
                
        # 3. Filter for invalid records using the negation of the valid condition (~valid_condition)
        invalid_df = df.filter(~valid_condition)
        
        # 4. Add the 'rejection_reason' column to the invalid dataframe.
        
        quarantine_df = invalid_df.withColumn("rejection_reason", 
            F.when(F.col("id").isNull(), "MISSING_COIN_ID")
             .when((F.col("current_price").isNull()) | (F.col("current_price") <= 0), "INVALID_PRICE")
             .when((F.col("total_volume").isNull()) | (F.col("total_volume") < 0), "INVALID_VOLUME")
             .otherwise("UNKNOWN_REASON")
        )
        
        return valid_df, quarantine_df

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    
    # --- THE WINDOWS FIX ---
    import os
    import sys
    
    if "SPARK_HOME" in os.environ:
        del os.environ["SPARK_HOME"]
        
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_SUBMIT_ARGS"] = "--conf spark.driver.bindAddress=127.0.0.1 pyspark-shell"
    
    # Bypass the Windows Store alias by pointing Spark directly to your .venv Python
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    # -----------------------
    
    # Initialize a fast, local Spark session for unit testing
    spark = (SparkSession.builder
             .master("local")
             .appName("Quarantine-Test")
             .config("spark.driver.host", "127.0.0.1")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .getOrCreate())
    
    # Create mock data with intentional errors
    mock_data = [
        ("bitcoin", 84000.0, 1000000.0),  # Valid
        (None, 2600.0, 500000.0),         # Invalid: Null ID
        ("ethereum", -150.0, 80000.0),    # Invalid: Negative Price
        ("solana", 120.0, -10.0),         # Invalid: Negative Volume
        ("dogecoin", 0.15, 0.0)           # Valid: Volume can be exactly 0
    ]
    
    columns = ["id", "current_price", "total_volume"]
    test_df = spark.createDataFrame(mock_data, columns)
    
    logger.info("--- INCOMING BRONZE DATA ---")
    test_df.show(truncate=False)
    
    engine = QuarantineEngine()
    valid_df, quarantine_df = engine.split_valid_and_quarantine(test_df)
    
    logger.info("--- VALID RECORDS (Heading to Silver) ---")
    valid_df.show(truncate=False)
    
    logger.info("--- QUARANTINED RECORDS (Heading to Audit) ---")
    quarantine_df.show(truncate=False)