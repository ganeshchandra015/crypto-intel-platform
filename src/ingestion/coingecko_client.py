import json
import logging
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests

logger = logging.getLogger(__name__)


class CoinGeckoClient:
    def __init__(self, api_key: Optional[str] = None):
        """
        Initialize the CoinGecko API v3 client.
        Persists HTTP connections via requests.Session and injects the demo API key header when provided.
        """
        self.base_url = "https://api.coingecko.com/api/v3"
        self.session = requests.Session()
        if api_key:
            self.session.headers.update({"x-cg-demo-api-key": api_key})

    def get_market_data(self, use_fixture: bool = False) -> List[Dict[str, Any]]:
        """
        Fetch top 50 cryptocurrency market snapshots by market cap.
        Reads from local_data/sample_market_data.json when use_fixture=True.
        """
        if use_fixture:
            fixture_path = Path(__file__).resolve().parents[2] / "local_data" / "sample_market_data.json"
            with open(fixture_path, "r", encoding="utf-8") as f:
                return json.load(f)

        endpoint = "/coins/markets"
        params = {
            "vs_currency": "usd",
            "order": "market_cap_desc",
            "per_page": 50,
            "page": 1,
            "sparkline": "false",
        }
        return self._make_request(endpoint, params)

    def _make_request(self, endpoint: str, params: Dict[str, Any]) -> List[Dict[str, Any]]:
        """
        Execute an HTTP GET request with bounded exponential backoff (2s, 4s, 8s)
        for HTTP 429, 5xx, and transient network errors. Fails fast on 4xx client errors.
        """
        max_retries = 3
        url = f"{self.base_url}{endpoint}"

        for attempt in range(max_retries):
            wait_seconds = 2 ** (attempt + 1)
            try:
                response = self.session.get(url, params=params, timeout=10)

                if response.status_code == 200:
                    return response.json()

                if response.status_code == 429 or 500 <= response.status_code < 600:
                    if attempt < max_retries - 1:
                        logger.warning(
                            f"API rate limit or server error ({response.status_code}). "
                            f"Retrying in {wait_seconds}s (attempt {attempt + 1}/{max_retries})..."
                        )
                        time.sleep(wait_seconds)
                    else:
                        logger.error(f"API error ({response.status_code}) on final attempt: {response.text}")
                    continue

                # Fail fast on non-retryable 4xx client errors (400, 401, 403, 404)
                logger.error(f"Fatal client error {response.status_code}: {response.text}")
                raise ValueError(f"Fatal client error {response.status_code}. Not retrying.")

            except requests.exceptions.RequestException as e:
                if attempt < max_retries - 1:
                    logger.warning(
                        f"Network error: {e}. Retrying in {wait_seconds}s "
                        f"(attempt {attempt + 1}/{max_retries})..."
                    )
                    time.sleep(wait_seconds)
                else:
                    logger.error(f"Network error on final attempt: {e}")

        raise RuntimeError(f"Max retries ({max_retries}) exceeded for {endpoint}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    client = CoinGeckoClient()

    logger.info("Testing Fixture Data Load...")
    fixture_data = client.get_market_data(use_fixture=True)
    logger.info(f"Successfully loaded {len(fixture_data)} records from fixture.")

    logger.info("Testing Live API Call...")
    live_data = client.get_market_data(use_fixture=False)
    logger.info(f"Successfully loaded {len(live_data)} records from live API.")
