import requests
import logging
import time
import json
from pathlib import Path
from typing import Dict, Any, List, Optional

# Set up logging so we can see our retries in action
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class CoinGeckoClient:
    def __init__(self, api_key: Optional[str] = None):
        """
        Initialize the client.
        1. Set the base URL (https://api.coingecko.com/api/v3).
        2. Set up a requests.Session() to persist connections.
        3. If an api_key is provided, add it to the session headers as 'x-cg-demo-api-key'. (Refer header format at "Coins List with Market Data")
        """
        self.base_url = "https://api.coingecko.com/api/v3"
        self.session = requests.Session() # Session object to persist connections and headers across requests. 
        if api_key:
            self.session.headers.update({'x-cg-demo-api-key': api_key})
            
       
    def get_market_data(self, use_fixture: bool = False) -> List[Dict[str, Any]]:
        """
        Public method to fetch the market snapshots.
        If use_fixture is True, read and return the JSON from local_data/sample_market_data.json.
        If False, call self._make_request() with the correct endpoint and parameters.
        
        Parameters needed for the API:
        vs_currency: usd
        order: market_cap_desc
        per_page: 50
        page: 1
        sparkline: false
        """
        
        if use_fixture:
            fixture_path = Path(__file__).parents[2] / "local_data" / "sample_market_data.json"
            with open(fixture_path, 'r') as f:
                return json.load(f)
        else:
            endpoint = "/coins/markets"
            params = {
                "vs_currency": "usd",
                "order": "market_cap_desc",
                "per_page": 50,
                "page": 1,
                "sparkline": False
            }
            return self._make_request(endpoint, params)
    
    
    def _make_request(self, endpoint: str, params: Dict[str, Any]) -> List[Dict[str, Any]]:
        """
        Internal method to execute the HTTP GET request with exponential backoff.
        
        Requirements:
        1. Loop up to a maximum of 3 retries.
        2. If response.status_code is 200, return the JSON.
        3. If status_code is 429 (Rate Limit) or 5xx (Server Error), log a warning, 
           sleep for (2 ^ attempt) seconds (2s, 4s, 8s), and retry.
        4. If status_code is 400, 401, 403, or 404, raise an Exception immediately (do not retry user errors).
        5. If max retries are exceeded, raise an Exception.
        """
        max_retries = 3
        for attempt in range(max_retries):
            try:
                # ALWAYS include a timeout in production network calls (e.g., 10 seconds)
                response = self.session.get(f"{self.base_url}{endpoint}", params=params, timeout=10)
                
                if response.status_code == 200:
                    return response.json()
                    
                elif response.status_code in [429] + list(range(500, 600)):
                    logger.warning(f"API Rate limit or server error ({response.status_code}). Retrying in {2 ** attempt}s...")
                    time.sleep(2 ** attempt) # ** represents exponentiation in Python, so 2 ** attempt is 2 raised to the power of attempt (2, 4, 8 seconds for attempts 0, 1, 2 respectively)
                    continue # Go to the next iteration of the loop
                    
                else:
                    # 400, 401, 403, 404
                    logger.error(f"Fatal client error {response.status_code}: {response.text}")
                    # Raising here without an overarching 'except Exception' breaks the loop immediately
                    raise ValueError(f"Fatal client error {response.status_code}. Not retrying.")
                    
            except requests.exceptions.RequestException as e:
                # This specifically catches network drops, DNS failures, and timeouts
                logger.warning(f"Network error: {e}. Retrying in {2 ** attempt}s...")
                time.sleep(2 ** attempt)
                
        # If the loop finishes without returning or raising a ValueError, we exhausted retries
        raise Exception(f"Max retries ({max_retries}) exceeded for {endpoint}")
    
if __name__ == "__main__":
    # This block allows you to test your code locally by running:
    # python src/ingestion/coingecko_client.py
    client = CoinGeckoClient()

    # Test 1: Load from fixture
    logger.info("Testing Fixture Data Load...")
    fixture_data = client.get_market_data(use_fixture=True)
    logger.info(f"Successfully loaded {len(fixture_data)} records from fixture.")

    # Test 2: Live API call
    logger.info("Testing Live API Call...")
    live_data = client.get_market_data(use_fixture=False)
    logger.info(f"Successfully loaded {len(live_data)} records from live API.")
    
    