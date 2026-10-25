# Ingestion Source: CoinGecko API > Coins > Coins List with Market Data 
(To query all the supported coins with price, market cap, volume and market related data)

# Ingestion Run Design
Run started
    |
    v
Call CoinGecko API
    |
    v
Receive response
    |
    v
Save raw payload
    |
    v
Save run metadata
    |
    v
Run completed



## Definition
Ingestion run is one complete attempt to bring data from source api to our data platform. The ingestion process will contain 2 important outcomes payload and metadata.

## Why We Need a Run ID
A 'Run ID' is a unique identifier to distinguish each ingestion attempt. Since multiple ingestion batches contain overlapping data, it makes it possible to reproduce one particular working ingestion batch in-case of failures. Other use case include identifying the basic metrics of the ingestion process like which parameters where used, how much data did we receive, did the run actually succeed etc

## Payload Versus Metadata
Payload is the actual data that we recieve after an ingestion step is completed or failed whereas Metadata describes this ingestion step event by recording its important parameters like runid, source, status, starting and completion timestamps, response status and types.

## Required Metadata Fields
Field	                            Why do we need it?
run_id	                            Unique identifier for each ingestion event
source	                            CoinGecko API
endpoint	                        https://api.coingecko.com/api/v3/coins/markets
started_at	
received_at	
status	
response_status	
response_bytes	
request_parameters	

