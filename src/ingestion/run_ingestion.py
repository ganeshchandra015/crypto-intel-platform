import sys
import logging
import argparse
from pathlib import Path

# Ensure repo root is importable locally and on Databricks (where exec() omits __file__)
if "__file__" in globals():
    REPO_ROOT = str(Path(__file__).resolve().parents[2])
else:
    cwd = Path.cwd().resolve()
    REPO_ROOT = str(next((p for p in [cwd, *cwd.parents] if (p / "src").is_dir()), cwd))

if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from src.ingestion.coingecko_client import CoinGeckoClient
from src.ingestion.storage_writer import RawStorageWriter


logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def get_dbutils():
    """Dynamically retrieves Databricks dbutils if running in the cloud environment."""
    try:
        from pyspark.dbutils import DBUtils
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.getOrCreate()
        return DBUtils(spark)
    except Exception:
        try:
            from databricks.sdk.runtime import dbutils

            return dbutils
        except Exception:
            return None


def main(use_fixture: bool, base_path: str) -> None:
    logger.info(f"Starting ingestion run. Mode: {'FIXTURE' if use_fixture else 'LIVE'}")
    logger.info(f"Target Storage Path: {base_path}")

    dbutils = get_dbutils()
    api_key = None

    if dbutils and not use_fixture:
        try:
            api_key = dbutils.secrets.get(scope="kv-crypto-intel-dev", key="crypto-intel-secrets")
            logger.info("Successfully retrieved API key from Azure Key Vault-backed scope.")
        except Exception as e:
            logger.warning(f"Could not retrieve API key from Key Vault (falling back to public tier): {e}")

    client = CoinGeckoClient(api_key=api_key)
    writer = RawStorageWriter(base_path=base_path)

    payload = client.get_market_data(use_fixture=use_fixture)
    logger.info(f"Retrieved {len(payload)} records from CoinGecko API.")

    saved_path = writer.write(
        payload=payload,
        source_system="coingecko",
        endpoint="/coins/markets",
        dbutils=dbutils,
    )
    logger.info(f"Successfully wrote raw data and metadata to: {saved_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Crypto-Intel Ingestion")
    parser.add_argument(
        "--use-fixture",
        action="store_true",
        help="Use local mock data instead of live API",
    )
    parser.add_argument(
        "--base-path",
        type=str,
        default="local_data/raw",
        help="Target storage path (local or abfss://)",
    )
    args = parser.parse_args()

    main(use_fixture=args.use_fixture, base_path=args.base_path)
