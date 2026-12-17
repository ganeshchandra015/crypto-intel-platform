import logging
import os
import sys

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def is_databricks() -> bool:
    """Returns True when running inside an Azure Databricks cluster runtime."""
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark(app_name: str = "CryptoIntel") -> SparkSession:
    """
    Returns an environment-agnostic SparkSession.
    - Databricks: reuses the cluster-managed SparkSession and enforces UTC.
    - Local Windows: applies local JVM networking and Python worker fixes with Delta Lake.
    """
    if is_databricks():
        spark = SparkSession.builder.getOrCreate()
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        return spark

    # Local Windows development workarounds (never executed on Databricks)
    from delta import configure_spark_with_delta_pip

    if "SPARK_HOME" in os.environ:
        del os.environ["SPARK_HOME"]

    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_SUBMIT_ARGS"] = "--conf spark.driver.bindAddress=127.0.0.1 pyspark-shell"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    builder = (
        SparkSession.builder
        .master("local")
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()
