import os
import sys
import logging
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

logger = logging.getLogger(__name__)

def get_spark(app_name: str = "CryptoIntel-Local") -> SparkSession:
    """
    Returns a configured Spark session. 
    Handles all Windows local networking and Python worker workarounds automatically.
    """
    if "SPARK_HOME" in os.environ:
        del os.environ["SPARK_HOME"]
        
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_SUBMIT_ARGS"] = "--conf spark.driver.bindAddress=127.0.0.1 pyspark-shell"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    builder = (SparkSession.builder 
        .master("local")
        .appName(app_name) 
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") 
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") 
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1"))
    
    return configure_spark_with_delta_pip(builder).getOrCreate()