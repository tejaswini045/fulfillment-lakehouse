# Fulfillment Lakehouse

[![CI](https://github.com/tejaswini045/fulfillment-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/tejaswini045/fulfillment-lakehouse/actions/workflows/ci.yml)

An end-to-end data engineering project that answers two questions an online retailer cares about:
**why are orders arriving late, and which supplier's failure would hurt sales most?**

It loads orders from PostgreSQL and parcel scans from MongoDB every day, cleans them through a
bronze / silver / gold Delta lakehouse in Spark, and serves a star schema for analysis. Neo4j
traces the supplier network. The Azure platform is written as code: Data Factory, Databricks,
Data Lake Storage, Synapse, Azure SQL and Key Vault.

![Dashboard](docs/dashboard.png)

## What it found

The data is simulated, with problems hidden in it on purpose. The pipeline had to find them.

| Finding | Evidence |
|---|---|
| Mumbai's warehouse became the main cause of late orders in November | About 9% of its orders were late before, about 65% after, nearly all delayed inside the warehouse |
| Carrier Charlie is late about six times as often as the others | 33% of deliveries late, against about 5% |
| 75% of sales depend on a supplier the company never buys from | Supplier 40 makes parts for three suppliers that feed *every* electronics supplier. No purchase report would show it |

## Architecture

```mermaid
flowchart LR
    PG[(PostgreSQL<br/>orders, customers, products)] --> ADF
    MG[(MongoDB<br/>shipment scans)] --> ADF
    CTL[(Azure SQL<br/>work list, watermarks)] <--> ADF
    ADF[Data Factory<br/>incremental copy] --> LAND[Landing<br/>JSON files]
    subgraph Lake[Data Lake Storage + Databricks]
        LAND --> B[Bronze<br/>raw, append-only]
        B --> S[Silver<br/>typed, de-duplicated]
        S --> G[Gold<br/>star schema, cube]
        S -.-> Q[Quality<br/>issues, check results]
    end
    G --> SYN[Synapse serverless SQL]
    G <--> N[(Neo4j<br/>supplier network)]
```

On a laptop, a small Python extractor stands in for Data Factory and writes the same landing files.
Everything after that is the same code that Databricks runs.

## Run it

You need Docker, and nothing else.

```bash
git clone https://github.com/tejaswini045/fulfillment-lakehouse.git
cd fulfillment-lakehouse
docker compose up --build --exit-code-from pipeline
```

This starts the three databases, loads 90 days of history plus three daily batches (about 20,000
orders and 116,000 scans), runs every check and redraws `docs/dashboard.png`.

## How it is tested

The simulator records the key of every fault it plants, and the tests require the pipeline to flag
**exactly** those records: no misses and no false alarms.

| Test | What it proves |
|---|---|
| Planted faults match caught faults, for 7 rules | Duplicate scans, reset clocks, missing orders, negative quantities, bad weights and messy city names are all caught |
| Three daily loads equal one full load | Incremental loading loses nothing, even with late scans |
| Re-running a batch, or an old batch out of order, changes nothing | Retries and backfills are safe |
| A failed batch does not move the watermark | The next run picks the same data up again |
| SCD type 2 history has no gaps or overlaps | Each order joins to exactly one version of a customer and a product |
| The Cypher query agrees with a separate Python version | The supplier-risk numbers are right |

CI runs all of this on every push, against real PostgreSQL, MongoDB and Neo4j with Delta tables.

## Where to look

| Path | Contents |
|---|---|
| [`src/lakehouse`](src/lakehouse) | The pipeline: `extract`, `bronze`, `silver`, `gold`, `quality`, `graph` |
| [`sql`](sql) | Source schema (3NF), control database, Synapse views |
| [`infra`](infra) | Bicep templates and the Data Factory pipeline |
| [`databricks`](databricks) | The Databricks job, as an asset bundle |
| [`docs/design.md`](docs/design.md) | Data model, and why each decision was made |
| [`docs/runbook.md`](docs/runbook.md) | Deploying to Azure, handling failures, backfilling |

## Status and limits

- The pipeline runs and is tested locally and in CI. The Azure templates compile in CI, but have
  **not been deployed to a live subscription** yet.
- A row deleted from PostgreSQL is not noticed, because extraction relies on `updated_at`. Change
  data capture would fix that.
- If a customer changes twice between two runs, only the last version is kept.

## Author

Tejaswini Yerra (https://github.com/tejaswini045)
