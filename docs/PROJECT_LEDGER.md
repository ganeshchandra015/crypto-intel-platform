### Crypto-Intel Project Ledger & Memory Context

1. Project Snapshot

Platform: Crypto-Intel Data Platform

Target Velocity: 4 Weeks (Production-Grade Portfolio)

Current Milestone: Week 3 & 4 - Cloud Deployment, Orchestration, & dbt

Current Status: In Progress

2. Infrastructure Checklist & State

[x] Local environment initialized (Python 3.11.0, .venv, VS Code)

[x] Azure ADLS Gen2 account created (externaldl) & container (cryptodata)

[x] Databricks Access Connector created and mapped to storage

[x] Storage Credential & External Location verified (externaldl_cryptodata)

[x] Storage read/write verified via Databricks notebook

[x] Azure Key Vault created (kv-crypto-intel-dev)

[x] Unity Catalog project catalog (crypto_intel_dev) and schemas (bronze, silver, gold)

[ ] Databricks Secret Scope mapped to Azure Key Vault

[ ] GitHub Repository created and synced to Databricks

3. Architecture Decision Records (ADRs)

ADR-001: Separation of Storage Access and Secret Management

Decision: Use Databricks Access Connector Managed Identity for ADLS Gen2 data plane; use Databricks Key Vault-backed Secret Scope for CoinGecko API keys.

Why: Avoids leaking storage account keys into notebooks/configs.

ADR-002: Deterministic Record Hashing (SHA-256)

Decision: Hash incoming natural attributes (coin_id, market_timestamp, current_price, total_volume) before Silver merge.

Why: Prevents unnecessary Delta Lake parquet rewrites during MERGE.

ADR-003: Defensive Quarantine Split

Decision: Split Bronze records into Valid and Quarantine streams before Delta insertion.

Why: Enterprise SLA protection. One corrupted record should never halt analytics.

ADR-004: Ingestion Decoupling via Local Fixtures

Decision: Build the ingestion client to accept a local mock payload during development.

Why: Guarantees immunity to CoinGecko free-tier rate limits (HTTP 429).

ADR-005: Strict UTC Timezone Partitioning

Decision: All timestamps and date partitions are calculated in UTC.

Why: Prevents data corruption during daylight saving changes or region migrations.

ADR-006: Local PySpark Abstraction & Cloud Writes

Decision: Encapsulate all Windows PySpark networking/Hadoop fixes into src/common/spark_utils.py. Defer actual Delta Lake save() operations to Linux-based cloud compute.

Why: Avoids dependency hell (missing winutils.exe and hadoop.dll) while preserving local unit testing capabilities.

4. Current Workstream: Cloud Deployment

Focus: Version control code to GitHub and sync with Databricks Workspace.

Acceptance Criteria: Code is pushed to a remote GitHub repository (excluding virtual environments and mock data) and successfully cloned into Databricks Repos.

5. Completed Workstreams

[x] Week 1: Ingestion Engine (coingecko_client.py), Storage Writer (storage_writer.py), and Orchestrator (run_ingestion.py) built and decoupled.

[x] Week 2: Medallion Architecture validated locally. Built Explicit Schema loader (bronze_loader.py), Quarantine Engine (quarantine.py), and Idempotent Upsert logic (silver_loader.py).