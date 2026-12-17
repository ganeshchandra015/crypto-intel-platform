import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List


class RawStorageWriter:
    def __init__(self, base_path: str = "local_data/raw"):
        self.base_path = base_path
        self.run_id = str(uuid.uuid4())
        self.ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    def write(
        self,
        payload: List[Dict[str, Any]],
        source_system: str,
        endpoint: str,
        dbutils=None,
    ) -> str:
        # Construct the logical Hive-partitioned path regardless of OS or Cloud
        logical_path = f"source={source_system}/ingest_date={self.ingest_date}/run_id={self.run_id}"

        metadata = {
            "run_id": self.run_id,
            "ingest_timestamp": datetime.now(timezone.utc).isoformat(),
            "source_system": source_system,
            "endpoint": endpoint,
            "record_count": len(payload),
        }

        payload_str = json.dumps(payload, indent=4)
        metadata_str = json.dumps(metadata, indent=4)

        # --- CLOUD WRITE (ADLS via Databricks) ---
        if self.base_path.startswith("abfss://") and dbutils is not None:
            target_dir = f"{self.base_path.rstrip('/')}/{logical_path}"
            dbutils.fs.put(f"{target_dir}/payload.json", payload_str, True)
            dbutils.fs.put(f"{target_dir}/metadata.json", metadata_str, True)
            return target_dir

        # --- LOCAL WRITE (Windows/Mac) ---
        else:
            target_dir = Path(self.base_path) / logical_path
            target_dir.mkdir(parents=True, exist_ok=True)

            with open(target_dir / "payload.json", "w", encoding="utf-8") as f:
                f.write(payload_str)
            with open(target_dir / "metadata.json", "w", encoding="utf-8") as f:
                f.write(metadata_str)

            return target_dir.as_posix()
