# We now have a decoupled API Client (coingecko_client.py) and a Storage Writer (storage_writer.py).
# We will orchestrate both by a central script. 
# This central script acts as the entry point for our Databricks Workflow.

import logging
import argparse

from src.ingestion.coingecko_client import CoinGeckoClient
from src.ingestion.storage_writer import RawStorageWriter

# Set up logging
logging.basicConfig(level = logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def main(use_fixture: bool):
    """
    Orchestrates the ingestion process.
    
    1. Initialize the CoinGeckoClient (no API key needed for fixture/free tier right now).
    2. Initialize the RawStorageWriter.
    3. Fetch the market data using the client.
    4. Log the number of records retrieved.
    5. Pass the payload to the writer's write_local() method. 
       (Pass source_system="coingecko" and endpoint="/coins/markets").
    6. Log the final saved path.
    """
    logger.info(f"Starting ingestion run. Mode: {'FIXTURE' if use_fixture else 'LIVE'}")
    client = CoinGeckoClient()
    writer = RawStorageWriter()
    # 3. Fetch the market data using the client.
    payload = client.get_market_data(use_fixture=use_fixture)
    # 4. Log the number of records retrieved.
    logger.info(f"Retrieved {len(payload)} records from CoinGecko API.")
    # 5. Pass the payload to the writer's write_local() method.
    saved_path = writer.write_local(payload=payload, source_system="coingecko", endpoint="/coins/markets")
    # 6. Log the final saved path.
    logger.info(f"Successfully wrote raw data and metadata to: {saved_path}")
    
    
if __name__ == "__main__":
    # We use argparse so we can trigger different modes from the command line
    parser = argparse.ArgumentParser(description="Run Crypto-Intel Ingestion")
    parser.add_argument("--use-fixture", action="store_true", help="Use local mock data instead of live API")
    args = parser.parse_args()
    
    main(use_fixture=args.use_fixture)