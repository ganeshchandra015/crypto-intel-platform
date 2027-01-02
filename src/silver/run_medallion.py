import argparse
import logging
import sys
from pathlib import Path
from datetime import datetime
from typing import Optional, Sequence

# Keep Databricks Python-script runner compatibility (exec() omits __file__)
if "__file__" in globals():
    project_root = Path(__file__).resolve().parents[2]
else:
    project_root = Path.cwd()
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.bronze.bronze_loader import BronzeLoader
from src.common.spark_utils import get_spark
from src.silver.quarantine import QuarantineEngine
from src.silver.silver_loader import SilverLoader

logger = logging.getLogger(__name__)


def _validate_iso_date(value: str) -> str:
    """Validate strict zero-padded YYYY-MM-DD date strings for Hive partition paths."""
    try:
        parsed = datetime.strptime(value, "%Y-%m-%d")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Invalid --ingest-date '{value}'. Expected YYYY-MM-DD.") from exc

    if parsed.strftime("%Y-%m-%d") != value:
        raise argparse.ArgumentTypeError(f"Invalid --ingest-date '{value}'. Expected zero-padded YYYY-MM-DD.")
    return value


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the Bronze -> Quarantine -> Silver Crypto-Intel Medallion pipeline.")
    parser.add_argument("--raw-base-path",required=True, help="Base raw path (e.g., abfss://cryptodata@externaldl.dfs.core.windows.net/raw or local_data/raw).")
    parser.add_argument("--ingest-date", required=True, type=_validate_iso_date,help="Target UTC ingestion date in YYYY-MM-DD format.")
    parser.add_argument("--catalog", default="crypto_intel_dev", help="Target Unity Catalog name (default: crypto_intel_dev).")
    parser.add_argument("--job-run-id", default="local-run", help="Run identifier written to _ingest_job_id (default: local-run).")
    parser.add_argument("--dry-run", action="store_true",  help="Skip all Delta table writes even when running on Databricks.")
    return parser.parse_args(argv)



def build_raw_path(raw_base_path: str, ingest_date: str) -> str:
    # TODO: Return "<base>/source=coingecko/ingest_date=<ingest_date>/run_id=*/payload.json"
    # Use string .rstrip("/") rather than pathlib.Path()
    ...


def run_pipeline(args: argparse.Namespace) -> None:
    # TODO:
    # 1. Build bronze / quarantine / silver table names dynamically from args.catalog
    # 2. Initialize Spark via get_spark("Crypto-Intel-Medallion") and the 3 loader classes
    # 3. Load raw_path into bronze_df (consider caching + unpersist() in finally)
    # 4. Decide empty-batch behavior (zero rows or missing path -> raise vs. clean return)
    # 5. If not args.dry_run, write Bronze FIRST so malformed rows stay replayable
    # 6. Call split_valid_and_quarantine(bronze_df, ingest_job_id=args.job_run_id)
    # 7. Log WARNING if quarantine_df has rows; write quarantine (unless dry_run) without failing batch
    # 8. If dry_run -> conform_and_deduplicate(); else -> process_valid_records()
    # 9. Emit one summary log line with ingest_date, job_run_id, and Bronze/Valid/Quarantine/Silver counts
    ...


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    run_pipeline(parse_args())
