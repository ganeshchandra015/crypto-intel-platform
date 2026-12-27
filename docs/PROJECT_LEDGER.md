# Crypto-Intel Project Ledger & Memory Context

## 1. Project Snapshot
- **Platform:** Crypto-Intel Data Platform
- **Target Velocity:** 4 Weeks (Production-Grade Portfolio)
- **Current Milestone:** Week 3 & 4 - Cloud Deployment, Orchestration, & dbt
- **Current Status:** In Progress

---

## 2. Infrastructure Checklist & State
- [x] Local environment initialized (Python 3.11.0, `.venv`, VS Code)
- [x] Azure ADLS Gen2 account created (`externaldl`) & container (`cryptodata`)
- [x] Databricks Access Connector created and mapped to storage
- [x] Storage Credential & External Location verified (`externaldl_cryptodata`)
- [x] Storage read/write verified via Databricks notebook
- [x] Azure Key Vault created (`kv-crypto-intel-dev`)
- [x] Unity Catalog project catalog (`crypto_intel_dev`) and schemas (`bronze`, `silver`, `gold`)
- [x] GitHub repository created and synced to Databricks Git Folders
- [ ] Databricks Secret Scope mapped to Azure Key Vault (`kv-crypto-intel-dev`)
- [ ] First cloud ingestion run verified in ADLS Gen2 (`raw/source=coingecko/...`)

---

## 3. Architecture Decision Records (ADRs)

### ADR-001: Separation of Storage Access and Secret Management
- **Decision:** Use Databricks Access Connector Managed Identity for ADLS Gen2 data plane; use Databricks Key Vault-backed Secret Scope for CoinGecko API keys.
- **Why:** Avoids leaking storage account keys into notebooks/configs; keeps driver permissions strictly separated between compute and identity.

### ADR-002: Deterministic Record Hashing (SHA-256)
- **Decision:** Hash incoming natural attributes (`coin_id`, `market_timestamp`, `current_price`, `total_volume`) before Silver merge.
- **Why:** Prevents unnecessary Delta Lake parquet rewrites during `MERGE` if the incoming snapshot is logically identical to the stored state.

### ADR-003: Defensive Quarantine Split
- **Decision:** Split Bronze records into Valid and Quarantine streams before Delta insertion rather than failing the entire batch on single-row anomalies.
- **Why:** Enterprise SLA protection. One corrupted record should never halt analytics for the remaining assets.

### ADR-004: Ingestion Decoupling via Local Fixtures
- **Decision:** Build the ingestion client to accept a local mock payload during development and testing.
- **Why:** Guarantees immunity to CoinGecko free-tier rate limits (HTTP 429) during code development.

### ADR-005: Strict UTC Timezone Partitioning
- **Decision:** All timestamps and date partitions (`ingest_date`) are calculated in UTC, regardless of execution environment local time.
- **Why:** Prevents data corruption and duplication during daylight saving changes or cluster region migrations.

### ADR-006: Local PySpark Abstraction & Cloud Writes
- **Decision:** Encapsulate all Windows PySpark networking/Hadoop fixes into `src/common/spark_utils.py`. Defer actual Delta Lake `.save()` operations to Linux-based cloud compute.
- **Why:** Avoids local Windows dependency hell (missing `winutils.exe` and `hadoop.dll`) while preserving fast local unit testing.

---

## 4. Current Workstream: Phase 3 — Cloud Ingestion & Secret Scope
- **Focus:** Finalize environment-agnostic ingestion (`storage_writer.py`, `run_ingestion.py`), map the Databricks Secret Scope to Azure Key Vault, and execute the `Ingest_API` Python script task in Databricks Workflows.
- **Acceptance Criteria:**
  - Updated ingestion scripts pushed to GitHub and pulled into Databricks Git Folder.
  - `Ingest_API` workflow task succeeds on Databricks compute targeting `abfss://cryptodata@externaldl.dfs.core.windows.net/raw`.
  - `payload.json` and `metadata.json` verified under `raw/source=coingecko/ingest_date=YYYY-MM-DD/run_id=<uuid>/` in ADLS Gen2.

---

## 5. Completed Workstreams
- [x] **Week 1:** Ingestion Engine (`coingecko_client.py`), Storage Writer (`storage_writer.py`), and Orchestrator (`run_ingestion.py`) built, decoupled, and tested locally.
- [x] **Week 2:** Medallion Architecture validated locally. Built Explicit Schema loader (`bronze_loader.py`), Quarantine Engine (`quarantine.py`), Idempotent Upsert logic (`silver_loader.py`), and shared Spark utility (`spark_utils.py`).
- [x] **DevOps Baseline:** Configured `.gitignore`, initialized clean project repo, pushed to GitHub, and connected to Databricks Git Folders.

## Post-Project Optimization Backlog
- [ ] **Raw Format Optimization (NDJSON / Size-Based Writer):** Evaluate switching `RawStorageWriter` from pretty-printed JSON arrays (`multiLine=true`) to newline-delimited JSON (NDJSON) when payload size exceeds a configurable threshold, and compare Spark read plans and per-row `_corrupt_record` handling across both formats.
- [ ] **Cost-Aware Cadence & Backfill Note (ADR Update):** Document the decision to run daily/weekly incremental batches instead of hourly runs to minimize Databricks compute spend, plus the 1-year historical backfill approach.

