# Walmart Lakehouse: Databricks · dbt · Airflow

An end-to-end data engineering project that builds a **medallion lakehouse** (Bronze → Silver → Gold) for a simulated Walmart retail dataset. Data is ingested incrementally from a hosted Postgres database into Delta tables on Databricks, transformed with **dbt** (metadata-driven One Big Table, SCD Type 2 dimensions, star schema), and orchestrated by **Apache Airflow** running in Docker.

---

## Table of contents

- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Data model](#data-model)
- [Pipeline walkthrough](#pipeline-walkthrough)
- [Repository structure](#repository-structure)
- [Getting started](#getting-started)
- [Orchestration (Airflow DAG)](#orchestration-airflow-dag)
- [Testing and data quality](#testing-and-data-quality)
- [Design decisions and known limitations](#design-decisions-and-known-limitations)
- [Possible improvements](#possible-improvements)
- [Acknowledgements](#acknowledgements)

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        PG[("Hosted Postgres<br/>raw schema")]
        S3[("AWS S3<br/>reviews.csv")]
    end

    subgraph Databricks["Databricks Lakehouse (Unity Catalog: walmart)"]
        direction LR
        B["Bronze<br/>Delta tables<br/>incremental + upsert"]
        ST["Silver Technical (silver_t)<br/>cleaned, incremental models"]
        SB["Silver Business (silver_b)<br/>One Big Table (OBT)"]
        G["Gold<br/>SCD2 dimensions + fact"]
        R["Gold: reviews<br/>streaming table"]
    end

    PG -->|"Lakeflow Connect<br/>cursor-based incremental load"| B
    S3 -->|"External location<br/>streaming table"| R
    B -->|dbt| ST
    ST -->|"dbt + Jinja template"| SB
    SB -->|"dbt ephemeral models<br/>+ snapshots"| G

    AF{{"Apache Airflow<br/>(Docker)"}} -.->|orchestrates| B
    AF -.->|orchestrates| ST
    AF -.->|orchestrates| SB
    AF -.->|orchestrates| G
```

| Layer | Schema | What lives here |
|---|---|---|
| Bronze | `walmart.bronze` | Raw copies of the six Postgres tables as Delta tables, kept current via incremental upserts |
| Silver (technical) | `walmart.silver_t` | One cleaned model per source table (`*_t`), incremental with `unique_key` upserts and a `processed_at` audit column |
| Silver (business) | `walmart.silver_b` | `obt`: a single wide table built from a metadata-driven Jinja template |
| Gold | `walmart.gold` | SCD Type 2 dimensions (dbt snapshots) and the fact table |

---

## Tech stack

| Area | Tools |
|---|---|
| Source database | Hosted PostgreSQL (originally [Ghost](https://ghost.build); see [Source database](#1-source-hosted-postgres)) |
| Lakehouse / compute | Databricks Free Edition, Delta Lake, Unity Catalog |
| Ingestion | Databricks Lakeflow Connect (Postgres connector), auto-ingest from S3 into a streaming table |
| Transformation | dbt Core + `dbt-databricks` adapter |
| Orchestration | Apache Airflow 3.x (custom Docker image with dbt installed) |
| Cloud storage | AWS S3 (external location) |
| Tooling | Python 3.11/3.12, `uv`, Docker Compose, Git/GitHub, VS Code |

---

## Data model

**Source tables (Postgres `raw` schema):** `customers`, `employees`, `orders`, `order_items`, `products`, `stores`.

### Gold layer (star schema)

| Table | Type | Notes |
|---|---|---|
| `dim_customers` | SCD Type 2 | `customer_id` + `customer_updated_timestamp` |
| `dim_products` | SCD Type 2 | `product_id` |
| `dim_stores` | SCD Type 2 | `store_id` |
| `dim_employees` | SCD Type 2 | `employee_id` |
| `dim_orders` | SCD Type 2 | Order-level context (status, payment method, timestamps); joined on `order_id` **and** `order_item_id` |
| `fact_orders` | Fact | Natural keys to each dimension plus measures: `total_amount`, `quantity`, `unit_price`, `line_amount` |

Each snapshot is defined in YAML using the `timestamp` strategy, and dbt adds `dbt_valid_from`, `dbt_valid_to`, `dbt_updated_at` and `dbt_scd_id` automatically. Current rows carry a far-future `dbt_valid_to` rather than `NULL`.

The dimensions are fed by **ephemeral models** (`eph_*`) that select from the OBT. Ephemeral models are compiled into CTEs and never materialised, so the snapshots read straight from them.

---

## Pipeline walkthrough

### 1. Source: hosted Postgres
The source is a Postgres database with a `raw` schema, created from the DDL and CSV files in `walmart_setup/walmart_dataset/`.

The project was originally built on **Ghost** (ghost.build), a hosted Postgres service aimed at AI agents. Ghost has announced it is winding down and no longer accepts new users, so a new setup needs a different Postgres. Any Postgres that **Databricks can reach over the network** will work, for example Neon, Supabase or Amazon RDS. The ingestion pipeline only needs the host, port, database name and credentials, so switching providers means updating the Databricks connection rather than changing any pipeline logic. A Postgres running only on your laptop will not be reachable from Databricks.

While on Ghost, the DDL and CSV loads were driven by an AI agent over MCP, and ad-hoc exploration ran against a **fork** of the database so the primary was never touched. Those two features were Ghost-specific and are not required for the pipeline.

### 2. Bronze: incremental ingestion
A Databricks Lakeflow Connect pipeline ingests all six tables into `walmart.bronze` as Delta tables. For every table it is configured with:

- a **cursor column** (`updated_timestamp`) so only rows newer than the last load are read
- a **primary key** so changed rows are **upserted** rather than duplicated
- history tracking off (source tables only need the current state)

Re-running the pipeline with no new source data upserts 0 rows, which confirms idempotency.

> **Terminology note:** this is *cursor-based (query-based) incremental loading*, a "CDC-style" pattern. It is not log-based CDC, which would require enabling change tracking or logical replication on the source. The trade-off is that hard deletes in the source are not detected.

### 3. Silver technical: cleaning and incremental models
One dbt model per source table (`customers_t`, `orders_t`, `order_items_t`, `products_t`, `employees_t`, `stores_t`):

- `materialized='incremental'` with a `unique_key` for upserts
- Jinja `is_incremental()` filter on `updated_timestamp`, using `coalesce(max(...), '1900-01-01')` on the first run
- `processed_at` column added for lineage/audit
- A custom `generate_schema_name` macro so each layer lands in a clean schema (`silver_t`, `silver_b`, `gold`) instead of `<target_schema>_<custom_schema>`

### 4. Silver business: metadata-driven One Big Table
`obt.sql` does not hard-code any joins. A Jinja `config` list describes every table (name, alias, columns, join condition) and a `for` loop generates the `SELECT`, the base `FROM`, and every `LEFT JOIN`. Adding a table or column means editing configuration only, and the query never changes. The result is a wide table (roughly 300K rows, 57 columns) that includes an `obt_processed_at` audit column.

### 5. Gold: dimensions and fact
Ephemeral models shape each dimension from the OBT, dbt snapshots maintain SCD2 history, and a fact model keeps keys and numeric measures. The snapshots are re-runnable without duplicating current rows.

### 6. Reviews (S3)
`reviews.csv` is dropped into an S3 bucket exposed to Databricks through a Unity Catalog **external location**. A **streaming table** (`walmart.gold.reviews`) ingests new files automatically. It is intentionally independent of the dimensional model and runs on its own schedule.

---

## Repository structure

```
.
├── src/walmart_de/              # Python package (Airflow / Databricks helper code)
├── walmart_dbt/                 # dbt project
│   ├── dbt_project.yml
│   ├── macros/                  # generate_schema_name override
│   ├── models/
│   │   ├── source/              # sources.yml
│   │   ├── silver_t/            # *_t models + properties.yml tests
│   │   ├── silver_b/            # obt.sql (metadata-driven)
│   │   └── gold/
│   │       ├── ephemeral/       # eph_* models
│   │       └── fact/            # fact_orders
│   ├── snapshots/               # dim_*.yml (SCD2)
│   └── tests/                   # singular tests
├── walmart_setup/
│   └── walmart_dataset/         # DDL + CSV source data
├── .gitignore
└── README.md
```

---

## Getting started

### Prerequisites

- Python 3.11 or 3.12 (check dbt's Python compatibility matrix before using a newer version)
- Docker Desktop (Windows users also need WSL2)
- A [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace (pick AWS)
- An AWS account (S3 bucket for `reviews.csv`)
- A hosted Postgres instance that Databricks can reach (see [Source database](#1-source-hosted-postgres))
- Git and a GitHub account

### 1. Clone and set up Python

```bash
git clone https://github.com/haszee/walmart_de.git
cd walmart_de
pip install uv
uv sync
```

### 2. Create the source database

Provision a Postgres database, create a `raw` schema, run the DDL from `walmart_setup/walmart_dataset/`, then load each CSV into its table (adjust file names to match the folder):

```bash
psql "$POSTGRES_URL" -c "CREATE SCHEMA IF NOT EXISTS raw;"
psql "$POSTGRES_URL" -f walmart_setup/walmart_dataset/<ddl-file>.sql
psql "$POSTGRES_URL" -c "\copy raw.customers FROM 'walmart_setup/walmart_dataset/data/customers.csv' CSV HEADER"
# repeat for employees, orders, order_items, products, stores
```

### 3. Set up Databricks

1. Create a Unity Catalog catalog named `walmart` with schemas `bronze`, `silver_t`, `silver_b` and `gold` (dbt creates the latter three if permitted).
2. Add a Postgres connection under **Data ingestion** using your database's host, port, database name and credentials, then create a pipeline that ingests all six tables into `walmart.bronze`. For each table set the cursor column, primary key, and history tracking to off.
3. Wrap the pipeline in a **Job** and note its **job ID** (Airflow will trigger it).
4. Create an S3 external location and a streaming table for `reviews.csv`.

### 4. Configure credentials

Never commit secrets. Copy `.env.example` to `.env` (next to the Airflow `docker-compose.yaml`) and fill it in:

```dotenv
AIRFLOW_UID=50000
DATABRICKS_HOST=https://<your-workspace>.cloud.databricks.com
DATABRICKS_TOKEN=<personal-access-token>
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<warehouse-id>
DATABRICKS_JOB_ID=<ingestion-job-id>
```

`profiles.yml` should read the token from the environment:

```yaml
walmart_project:          # must match `profile:` in dbt_project.yml
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: walmart
      schema: dbt_schema
      host: "{{ env_var('DATABRICKS_HOST') | replace('https://', '') }}"
      http_path: "{{ env_var('DATABRICKS_HTTP_PATH') }}"
      token: "{{ env_var('DATABRICKS_TOKEN') }}"
      threads: 1
```

### 5. Run dbt locally (optional sanity check)

```bash
cd walmart_dbt
dbt debug
dbt source freshness
dbt run --select silver_t
dbt test --select silver_t
dbt run --select silver_b
dbt run --select gold.ephemeral
dbt snapshot
dbt run --select gold.fact
```

Use `dbt run --full-refresh` after changing incremental model logic.

### 6. Start Airflow

From the directory containing `docker-compose.yaml`:

```bash
docker compose up -d --build
```

Open <http://localhost:8080> and sign in with the default credentials from the compose file, then unpause and trigger the `orchestrate` DAG.

Key compose changes from the stock Airflow file:

- builds a custom image from the `Dockerfile` (adds `dbt-core`, `dbt-databricks`, `databricks-sdk`)
- bind-mounts the dbt project into the containers
- `AIRFLOW__CORE__LOAD_EXAMPLES=false`

---

## Orchestration (Airflow DAG)

The DAG (`orchestrate`) is scheduled **daily at 11:00 UTC** (`0 11 * * *`) with `catchup=False`.

```mermaid
flowchart LR
    A[ingest_cdc] --> B[clean_target] --> C[source_freshness] --> D[silver_technical]
    D --> E[silver_technical_tests] --> F[silver_business] --> G[silver_business_tests]
    G --> H[gold_ephemeral] --> I[gold_dimensions] --> J[gold_facts]
```

- **`ingest_cdc`**: triggers the Databricks ingestion job with the Databricks SDK (`jobs.run_now`) and then **polls `get_run` until the run reaches a terminal state**. This matters because `run_now` returns immediately, so without polling downstream dbt tasks would start before ingestion finishes. A failed run raises an exception and halts the DAG.
- **dbt tasks** are split by layer (`dbt run --select silver_t`, `dbt test --select silver_t`, `dbt snapshot`, and so on) instead of a single `dbt run`. This gives per-layer visibility, retries and failure isolation without needing Astronomer Cosmos.
- Bash tasks use `cwd` to run from the dbt project directory inside the container.
- `clean_target` removes dbt's `target/` and `logs/` residue, which otherwise caused stale-manifest errors inside the container.

The S3 reviews streaming table is independent and is not part of this DAG.

---

## Testing and data quality

| Check | Where |
|---|---|
| Source freshness | `dbt source freshness` (first DAG step) |
| `unique` and `not_null` on keys | `silver_t` `properties.yml` |
| Non-negative price (`price >= 0`) | Custom `where`-config test on `products_t` |
| Severity levels | Tests can be set to `warn` or `error` with thresholds |
| OBT key integrity | Singular test in `tests/`: returns rows if any key (order, order item, product, store, employee, customer) is NULL |
| Tests gate the next layer | Silver technical tests must pass before the OBT builds |

---

## Design decisions and known limitations

**Why an OBT before the star schema?**
The OBT lets transformation logic be written once and reused. The gold dimensions are then thin projections of it.

**Why ephemeral models for the gold layer?**
They keep dimension logic in version-controlled SQL without creating extra intermediate tables.

**Natural keys instead of surrogate keys.**
The fact table carries source keys directly, so no surrogate-key lookup is needed. With surrogate keys, you would join the fact to each dimension on natural key plus validity window.

**Fact table grain and employee fan-out.**
The source data links employees to **stores**, not to **orders**. Because the OBT joins employees on `store_id`, each order item row is repeated once per employee at that store. As a result:

- the fact table is not at a clean one-row-per-order-item grain
- summing `line_amount` or `total_amount` directly from `fact_orders` will **overcount**, and `total_amount` (an order-level value) is additionally repeated across items
- `dim_orders` must be joined on both `order_id` and `order_item_id`, otherwise rows multiply

Safer options are to drop `employee_id` from the fact and treat employees as a store-level (snowflake) dimension, or to de-duplicate to the order-item grain before aggregating.

**Incremental loads do not capture deletes.**
Cursor-based ingestion only sees inserts and updates. Handle deletes with soft-delete flags (`is_active`) or move to log-based CDC.

**Dev schema naming.**
The default `dbt_schema` target schema is for development. In production, targets should write directly to `silver_t`, `silver_b` and `gold`.

**Source database provider.**
The original Ghost database is being shut down by its provider (see [Source database](#1-source-hosted-postgres)). The pipeline itself is provider-agnostic, but the Databricks connection details must be updated for whichever Postgres replaces it.

---

## Possible improvements

- Migrate the source database off Ghost and re-validate the Lakeflow ingestion against the new host
- Add a surrogate-key strategy (`dbt_utils.generate_surrogate_key`) and join the fact to the dimension's validity window
- Fix the fact grain (see above) and add `relationships` tests between fact and dimensions
- CI with GitHub Actions: `dbt build` on pull requests against a dev schema
- Replace PAT with OAuth/service principal auth for Databricks
- Move secrets into an Airflow connection or secrets backend
- Add `dbt docs generate` and publish the lineage graph
- Alerting on DAG failure (email or Slack)
- Fold the reviews streaming table into a reporting model for sentiment analysis

---

## Acknowledgements

- [Databricks](https://www.databricks.com), [dbt Labs](https://www.getdbt.com), [Apache Airflow](https://airflow.apache.org), and [Ghost](https://ghost.build) (original source database)