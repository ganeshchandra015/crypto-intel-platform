import uuid
import json 
from datetime import datetime, timezone
from typing import List, Dict, Any
from pathlib import Path

class RawStorageWriter:
    def __init__(self, base_path: str = "local_data/raw"):
        """
        Initializes the writer. 
        Generates a unique run_id (UUID) and the current UTC date string (YYYY-MM-DD) for this specific ingestion run.
        """
        
        self.base_path = Path(base_path)
        
        self.run_id = str(uuid.uuid4()) # Generate a unique ID for this execution
        
        self.ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d") # Get current timestamp in UTC format YYYY-MM-DD
        
    def write_local(self, payload: List[Dict[str, Any]], source_system: str, endpoint: str) -> str:
        """
        Writes the payload and metadata to the local file system.
        
        1. Construct the target directory path:
           {self.base_path}/source={source_system}/ingest_date={self.ingest_date}/run_id={self.run_id}/
        2. Create the directories if they don't exist (hint: path.mkdir(parents=True, exist_ok=True)).
        3. Write the `payload` to `payload.json`.
        4. Construct a metadata dictionary containing:
           - run_id
           - ingest_timestamp (ISO 8601 string)
           - source_system
           - endpoint
           - record_count (length of payload)
        5. Write the metadata dictionary to `metadata.json`.
        6. Return the string path of the created directory.
        """
        
        # Construct the target directory path
        target_dir = self.base_path / f"source={source_system}" / f"ingest_date={self.ingest_date}" / f"run_id={self.run_id}"
        
        # Create the directories if they don't exist
        target_dir.mkdir(parents=True, exist_ok=True)
        
        # Write the payload to payload.json
        payload_path = target_dir / "payload.json"
        with open(payload_path, 'w') as f:
            json.dump(payload, f, indent=4)
        
        # Construct metadata dictionary
        metadata = {
            "run_id": self.run_id,
            "ingest_timestamp": datetime.now(timezone.utc).isoformat(),
            "source_system": source_system,
            "endpoint": endpoint,
            "record_count": len(payload)
        }
        
        # Write the metadata to metadata.json
        metadata_path = target_dir / "metadata.json"
        with open(metadata_path, 'w') as f:
            json.dump(metadata, f, indent=4)
        
        # Return the string path of the created directory but since str(target_dir) outputs Windows backslashes (\). 
        # Databricks, Unity Catalog, and Azure Data Lake run on Linux and expect forward slashes (/). 
        # When this code runs in the cloud, passing backslashes to a downstream PySpark job will 
        # cause PathNotFound errors.
        return target_dir.as_posix()
    
if __name__ == "__main__":
    # Test script
    dummy_payload = [{"coin_id": "bitcoin", "price": 60000}, {"coin_id": "ethereum", "price": 3000}]
    writer = RawStorageWriter()
    saved_path = writer.write_local(payload=dummy_payload, source_system="coingecko", endpoint="/coins/markets")
    print(f"Successfully wrote raw data and metadata to: {saved_path}")