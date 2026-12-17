# Crypto-Intel Data Platform

## 1. Project Definition

Crypto-Intel is an enterprise-grade, hourly batch data platform for cryptocurrency market intelligence. It ingests market snapshots from the CoinGecko API, stores immutable raw payloads in Azure Data Lake Storage Gen2 (ADLS Gen2), processes records through an ACID-compliant Medallion Architecture using Azure Databricks and Delta Lake, and publishes tested analytics tables through dbt.

The platform is engineered around core production data engineering patterns:
- **Resilient API Ingestion:** Rate-limiting circuit breakers, exponential backoff, and local test fixtures.
- **Strict Idempotency:** Deterministic hashing and composite merge keys ensuring safe replays without duplicate records.
- **Defensive Data Quality:** Explicit schema enforcement and automated quarantine routing for corrupted records.
- **Enterprise Governance:** Identity-based storage access via Unity Catalog and credential protection with Azure Key Vault.
- **Cost & Compute Optimization:** Native orchestration on single-node Databricks clusters without expensive separate warehouse runtimes.

This is an hourly scheduled batch platform. It is deliberately designed for analytical depth, auditability, and data integrity.

---

## 2. Business Outcome

The platform provides a validated analytical foundation for market research, monitoring asset movements, and historical performance tracking.

Key analytical questions answered:
- Which cryptocurrencies demonstrate the highest trading volume and market capitalization?
- What are the 1-hour and 24-hour return profiles for each asset?
- Which assets are experiencing abnormal 7-day rolling price volatility?
- Can every metric in the Gold layer be audited back to its exact raw API payload?
- Is the analytical data complete, fresh, and within expected quality tolerances?

---

## 3. Scope & Boundaries

### In Scope
- Automated CoinGecko market snapshot ingestion with rate-limit protection.
- Immutable raw JSON landing with operational metadata tracking.
- Bronze (raw-shaped Delta), Silver Curated (deduplicated Delta), and Silver Quarantine (isolated bad records).
- Deterministic change detection via SHA-256 record hashing.
- Idempotent backfill and reprocessing for targeted date ranges.
- dbt transformations for Gold analytical marts and automated test contracts.
- Unity Catalog governance using Azure Access Connector (Managed Identity).
- Databricks Workflows multi-task orchestration.
- Automated CI/CD validation via GitHub Actions.

### Deliberately Out of Scope (Phase 1)
- Continuous streaming (Kafka/Event Hubs) — batch hourly snapshots satisfy the analytical requirements while keeping compute costs minimal.
- Machine learning or predictive pricing models — raw data integrity and trustworthy analytics take precedence.
- Multi-cloud federation — focused on deep Azure and Databricks best practices.

---

## 4. Target Architecture

### End-to-End Pipeline Flow
```mermaid
flowchart TD
    subgraph INGESTION["1. Ingestion Engine (Python)"]
        CG[CoinGecko REST API] -->|Live Run / Rate-Limited| CLI[API Client & Circuit Breaker]
        LOC[Local Mock Fixtures] -->|Local Dev & Integration Tests| CLI
        CLI --> RAW[ADLS Gen2: /raw/.../payload.json]
        CLI --> META[ADLS Gen2: /raw/.../metadata.json]
    end

    subgraph MEDALLION["2. Medallion Processing & Governance (Unity Catalog: crypto_intel_dev)"]
        RAW -->|Append Raw Payload| BRONZE[Bronze Delta: raw_market_snapshots]
        
        BRONZE --> PYSPARK[PySpark Validation & Quarantine Engine]
        
        PYSPARK -->|Malformed / Missing Required / Bad Types| QUARANTINE[Silver Delta: quarantine_market_snapshots]
        
        PYSPARK -->|Valid Records + SHA-256 Hash| DEDUP[Deduplication on Business Key]
        
        DEDUP -->|Delta MERGE on coin_id + market_timestamp| SILVER[Silver Delta: fct_market_snapshots]
    end

    subgraph ANALYTICS["3. Analytics & Dimensional Modeling (dbt-databricks)"]
        SILVER --> DBT[dbt Transformation Engine]
        DBT -->|Window Functions & Rolling Returns| GOLD_HOURLY[Gold Delta: coin_hourly_metrics]
        DBT -->|7-Day Volatility Calculations| GOLD_VOL[Gold Delta: coin_volatility_signals]
        DBT -->|dbt Test Assertions| TESTS[Freshness, Uniqueness, Not-Null Tests]
    end

    subgraph PLATFORM["4. Platform Orchestration & Security"]
        KV[Azure Key Vault] -. Key Vault-backed Secret Scope .-> CLI
        MI[Access Connector Managed Identity] -. Storage Credential .-> MEDALLION
        WF[Databricks Workflows] --> INGESTION
        WF --> MEDALLION
        WF --> ANALYTICS
    end
```
---

## 5. Security & Storage Access Flow
```mermaid
flowchart LR
    A[Databricks Workflow Task] --> B[Python Ingestion Client]
    C[Azure Key Vault: kv-crypto-intel-dev] --> D[Key Vault-backed Secret Scope]
    D -. API Key .-> B

    E[Access Connector: Managed Identity] --> F[Unity Catalog Storage Credential]
    F --> G[Unity Catalog External Location: externaldl_cryptodata]
    G -. Governed Read/Write .-> H[ADLS Gen2: cryptodata]
```
---

## 6. Layer Responsibilities

| Layer | Physical Path / Catalog Target | Storage Format | Contract & Idempotency Strategy |
|-------|-------------------------------|----------------|----------------------------------|
| Raw Landing | `abfss://cryptodata@externaldl.dfs.core.windows.net/raw/source=coingecko/...` | Immutable JSON + Metadata | Append-only UTC date & `run_id` partitioned raw API payloads |
| Bronze | `crypto_intel_dev.bronze.raw_market_snapshots` | Delta Lake | Explicit `StructType` schema enforcement + lineage columns (`_ingested_at`, `_source_file`) |
| Silver Quarantine | `crypto_intel_dev.silver.quarantine_market_snapshots` | Delta Lake | Isolated quality failures with explicit `rejection_reason` and original payload |
| Silver Curated | `crypto_intel_dev.silver.fct_market_snapshots` | Delta Lake | Deduplicated, SHA-256 hashed records merged idempotently on `(coin_id, market_timestamp)` |
| Gold Analytics | `crypto_intel_dev.gold.coin_hourly_metrics`, `crypto_intel_dev.gold.coin_volatility_signals` | Delta Lake (via dbt) | Analytics-ready marts validated with dbt uniqueness, not-null, bounds, and freshness tests |

---

## 7. Data Contracts & Table Specifications

Silver Curated Table (crypto_intel_dev.silver.fct_market_snapshots)
- Business Key: (coin_id, market_timestamp)

- Hash Check: record_hash = SHA256(concat_ws('||', coin_id, market_timestamp, current_price, total_volume))

| Column | Type | Nullable | Validation Rules | Description |
|--------|------|----------|-----------------|-------------|
| `coin_id` | `STRING` | NO | Alpha-numeric slug | CoinGecko asset identifier (e.g., `bitcoin`) |
| `symbol` | `STRING` | NO | Uppercase | Trading ticker symbol (e.g., `BTC`) |
| `name` | `STRING` | NO | Non-empty | Asset display name |
| `market_timestamp` | `TIMESTAMP` | NO | Parseable ISO-8601 | Valuation timestamp reported by source |
| `current_price` | `DECIMAL(18, 8)` | NO | Value > 0 | Spot price in USD |
| `market_cap` | `DECIMAL(24, 2)` | YES | Value >= 0 | Market capitalization in USD |
| `total_volume` | `DECIMAL(24, 2)` | NO | Value >= 0 | 24-hour aggregate trading volume in USD |
| `price_change_24h` | `DECIMAL(18, 8)` | YES | Any real value | Absolute dollar change in past 24 hours |
| `market_cap_rank` | `INTEGER` | YES | Value > 0 | Current market-cap ranking |
| `record_hash` | `STRING` | NO | 64-char Hex SHA-256 | Hash for change detection and deduplication |
| `_ingest_job_id` | `STRING` | NO | UUID | Lineage back to pipeline execution |
| `_ingested_at` | `TIMESTAMP` | NO | UTC Timestamp | System landing time |

Silver Quarantine Table (crypto_intel_dev.silver.quarantine_market_snapshots)
| Column | Type | Description |
|--------|------|-------------|
| `raw_payload` | `STRING` | The unparsed or corrupted source record string |
| `rejection_reason` | `STRING` | Explicit failure rule (e.g., `MISSING_COIN_ID`, `INVALID_PRICE`, `INVALID_VOLUME`, `UNPARSEABLE_TIMESTAMP`) |
| `failed_at` | `TIMESTAMP` | UTC timestamp when the record was rejected |
| `_ingest_job_id` | `STRING` | Pipeline run identifier for audit and triage |

---

## 8. Storage Layout
### The ADLS Gen2 cryptodata container layout:
```
abfss://cryptodata@externaldl.dfs.core.windows.net/
├── raw/
│   └── source=coingecko/
│       └── ingest_date=YYYY-MM-DD/
│           └── run_id=<uuid>/
│               ├── payload.json
│               └── metadata.json
├── managed/                             <-- Unity Catalog managed storage
│   └── crypto_intel_dev/
│       ├── bronze.db/
│       │   └── raw_market_snapshots/
│       ├── silver.db/
│       │   ├── fct_market_snapshots/
│       │   └── quarantine_market_snapshots/
│       └── gold.db/
│           ├── coin_hourly_metrics/
│           └── coin_volatility_signals/
└── checkpoints/                         <-- Streaming/Incremental execution state

```
## 9. Pipeline Behavior & Idempotency Rules
### 1. Ingestion Phase
- Pull market data for top configured assets (default: top 50 by market cap).
- Wrap requests in a retry loop (bounded exponential backoff for HTTP 429, 500, 502, 503, 504).
- Support a --use-fixture mode for local integration testing to eliminate API quota exhaustion.
- Write raw output to an immutable storage path tagged by UTC ingest_date and run_id.
- Write operational metadata (run_id, ingest_timestamp, source_system, endpoint, record_count).

### 2. Bronze to Silver Processing Phase
- Read raw batch via explicit StructType schema.
- Validate required fields, types, and logical boundaries.
- Forking Step:
        - Route failing records to crypto_intel_dev.silver.quarantine_market_snapshots.
        - Pass valid records to the transformation stage.
- Compute record_hash on valid records.
- Deduplicate valid records within the current batch on (coin_id, market_timestamp).
- Execute Delta MERGE into fct_market_snapshots:

```SQL
MERGE INTO crypto_intel_dev.silver.fct_market_snapshots AS target
USING valid_incoming_data AS source
ON target.coin_id = source.coin_id
   AND target.market_timestamp = source.market_timestamp
WHEN MATCHED AND target.record_hash <> source.record_hash THEN
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *

```
### 3. Silver to Gold dbt Phase
- Read exclusively from crypto_intel_dev.silver.fct_market_snapshots.
- Compute analytical models using SQL window functions:
- 1-hour return: (current_price - lag(current_price, 1)) / lag(current_price, 1)
- 24-hour return: (current_price - lag(current_price, 24)) / lag(current_price, 24)
- 7-day volatility: Rolling 7-day average price and rolling 7-day standard deviation.
- Enforce dbt automated assertions (unique, not_null, dbt_utils.expression_is_true, source freshness).

## 10. Data Quality & Error Handling Matrix

| Anomaly Type | Example Scenario | System Response | Alert Level |
|--------------|-----------------|-----------------|-------------|
| Individual Record Error | `current_price = -12.50` or unparseable timestamp | Record written to `quarantine_market_snapshots`. Job continues. | INFO / WARN |
| Systemic API Schema Drift | API removes `current_price` column entirely | PySpark fails schema assertion. Job aborts. Raw payload preserved. | CRITICAL |
| Network / Quota Failure | HTTP 429 Rate Limit exceeded after 3 retries | Job aborts cleanly. Run metadata records HTTP status. No storage corruption. | ERROR |
| Upstream Stale Data | API returns yesterday's timestamp | dbt freshness test flags stale partition. Metrics fail validation. | WARN |

## 11. Security & Identity Architecture
- Azure Key Vault (kv-crypto-intel-dev): Holds API keys. Databricks accesses it exclusively via an Azure Key Vault-backed Secret Scope. No credentials in code, notebooks, or configs.

- Databricks Access Connector: System-Assigned Managed Identity granted Storage Blob Data Contributor on ADLS Gen2 externaldl.

- Unity Catalog: Manages tables and schemas inside catalog crypto_intel_dev. Enforces access control lists (ACLs) without passing storage keys.

- Principle of Least Privilege: Developer workspaces and pipelines do not require Storage Account Contributor control-plane permissions.

## 12. 4-Week Accelerated Execution Plan
    ## Week 1: Ingestion Engine, Local Testing & Landing Zone

    - Build decoupled Python ingestion engine (`CoinGeckoClient`).
    - Implement exponential backoff, rate limiting, and offline test fixtures.
    - Implement landing zone storage writer (local file system and ADLS Gen2).
    - Establish Unity Catalog `crypto_intel_dev` catalog and schema layout.

    ## Week 2: Bronze & Silver Medallion with PySpark

    - Implement PySpark explicit schema definition and JSON parsing.
    - Build the Quarantine Engine: condition-based splitting of dirty records.
    - Implement SHA-256 deterministic record hashing.
    - Build the idempotent Delta Lake `MERGE` job with deduplication.

    ## Week 3: Cloud Deployment & Analytical Modeling with dbt

    - Deploy ingestion and Medallion PySpark jobs to Databricks Workflows and Unity Catalog.
    - Configure `dbt-databricks` connected to single-node Databricks compute.
    - Build staging models and Gold marts (`coin_hourly_metrics`, `coin_volatility_signals`).
    - Implement SQL window functions (rolling returns, moving averages, volatility) and dbt tests.

    ## Week 4: Orchestration, CI/CD & Portfolio Defense

    - Build Databricks Multi-Task Workflow chaining Ingestion → Silver → dbt.
    - Configure GitHub Actions workflow for pull-request testing and linting.
    - Author operational runbooks and disaster recovery replay documentation.
    - Prepare architecture defense walkthrough and technical interview talking points.


## 13. Definition of Done (Interview-Ready Standard)
The platform is considered complete when:

- An end-to-end automated workflow ingests, cleans, isolates bad data, and generates Gold tables without manual intervention.

- The pipeline can be rerun against the same raw files multiple times without creating duplicate rows in Silver or Gold.

- Introducing an intentionally malformed JSON record routes the record to the quarantine table while valid records process successfully.

- An intentional schema disruption (e.g., dropping a required column) safely aborts the job before corrupting Delta tables.

- All dbt models pass automated data tests (not_null, unique, positive bounds).

- Zero secrets or storage keys exist in Git.

- You can speak clearly to every architectural tradeoff, failure scenario, and design decision.