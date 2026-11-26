# Restaurant Analytics Lakehouse on Azure Databricks

An end-to-end data engineering project that builds a **Medallion (Bronze → Silver → Gold) Lakehouse** for a restaurant chain (*Spice Route*, 5 outlets across the UAE). It combines **real-time order streaming**, **CDC ingestion from an operational SQL database**, **declarative data-quality rules**, **LLM-powered review sentiment analysis**, and **Databricks AI/BI Dashboards**, all governed by **Unity Catalog**.

![Azure](https://img.shields.io/badge/Azure-0078D4?logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-4479A1?logo=microsoftsqlserver&logoColor=white)

---

## Business Problem

Restaurant operations data is split across two worlds:

- **Live orders** arrive continuously from POS / delivery apps.
- **Master data** (customers, restaurants, menus) and **customer reviews** live in an operational Azure SQL database that changes over time.

The business wants a single, trusted source of truth to answer:

- How are sales trending by day, hour, order type and food category?
- Who are our most valuable customers, and who is at risk of churning?
- What are customers complaining about: delivery, food quality, pricing or portion size?

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        GEN["Python order simulator<br/>(04_eventhub_orders.py)"]
        SQLDB[("Azure SQL Database<br/>customers · restaurants · menu_items<br/>historical_orders · reviews")]
    end

    subgraph ING["Ingestion"]
        EH["Azure Event Hubs<br/>(Kafka endpoint)"]
        LC["Lakeflow Connect<br/>(CDC / Change Tracking)"]
    end

    subgraph BRONZE["01_bronze (raw)"]
        B_ORD["orders<br/><i>streaming table</i>"]
        B_HIST["historical_orders"]
        B_MASTER["customers · restaurants<br/>menu_items"]
        B_REV["reviews"]
    end

    subgraph SILVER["02_silver (cleaned + validated)"]
        S_FO["fact_orders"]
        S_FOI["fact_order_items"]
        S_FR["fact_reviews<br/>+ LLM sentiment & issues"]
        S_DIM["dim_customers · dim_restaurants<br/>dim_menu_items"]
    end

    subgraph GOLD["03_gold (business-ready)"]
        G_SALES["d_sales_summary"]
        G_C360["d_customer_360"]
        G_REV["d_restaurant_reviews"]
    end

    AI["Mosaic AI<br/>ai_query() · gpt-oss-20b"]
    DASH["Databricks AI/BI<br/>Dashboards"]

    GEN -->|JSON events| EH -->|Spark Declarative Pipeline| B_ORD
    SQLDB --> LC
    LC --> B_HIST & B_MASTER & B_REV
    B_HIST -.->|one-time backfill| B_ORD

    B_ORD --> S_FO & S_FOI
    B_REV --> S_FR
    AI -.-> S_FR

    S_FO --> G_SALES & G_C360
    S_FOI --> G_C360
    S_FR --> G_C360 & G_REV
    B_MASTER --> S_DIM
    S_DIM --> G_C360
    S_DIM --> G_REV

    G_SALES & G_C360 & G_REV --> DASH

    UC["Unity Catalog: governance, lineage, access control across all layers"]
```

<details>
<summary>Detailed architecture diagram (image)</summary>

![Project architecture](projects/databricks-e2e-project/diagrams/project_architecture.png)

</details>

---

## Tech Stack

| Area | Technology |
|---|---|
| Cloud | Microsoft Azure |
| Streaming source | Azure Event Hubs (consumed via its Kafka-compatible endpoint) |
| Operational DB | Azure SQL Database with Change Tracking / CDC enabled |
| CDC ingestion | Databricks **Lakeflow Connect** (SQL Server connector + ingestion gateway) |
| Transformation | **Spark Declarative Pipelines** (Lakeflow / DLT) in PySpark and SQL |
| Storage format | **Delta Lake** (streaming tables + materialized views) |
| Data quality | Pipeline **expectations** (`expect_all_or_drop`, `CONSTRAINT ... EXPECT`) |
| AI / NLP | Databricks **Mosaic AI** `ai_query()` with `databricks-gpt-oss-20b` |
| Governance | **Unity Catalog** (`catalog.schema.table` namespaces per layer) |
| BI | Databricks AI/BI Dashboards |
| Data generation | Python, pandas, Faker, azure-eventhub SDK |

---

## Data Model

### Bronze: `01_bronze`
Raw data, landed as-is.
- `orders`: live orders parsed from Event Hubs JSON payloads (streaming).
- `historical_orders`, `customers`, `restaurants`, `menu_items`, `reviews`: replicated from Azure SQL through Lakeflow Connect (CDC keeps them in sync with inserts and updates at the source).

### Silver: `02_silver`
Cleaned, typed and validated. Bad rows are **dropped by expectations** and the drops are visible in pipeline metrics.

| Table | Grain | Highlights |
|---|---|---|
| `fact_orders` | 1 row / order | Derived `order_date`, `order_hour`, `day_of_week`, `is_weekend`, `item_count`; validates IDs, status, payment method, amount > 0 |
| `fact_order_items` | 1 row / item in an order | JSON `items` array parsed and **exploded**; validates quantity, price, subtotal > 0 |
| `dim_customers`, `dim_restaurants`, `dim_menu_items` | 1 row / entity | Master data from Azure SQL, kept in sync through CDC |
| `fact_reviews` | 1 row / review | Each review is sent to an LLM via `ai_query()` and returns **sentiment** plus 4 issue flags with reasons (delivery, food quality, pricing, portion size) |

### Gold: `03_gold`
Business-level aggregates (materialized views) that feed dashboards.

| Table | Purpose |
|---|---|
| `d_sales_summary` | Daily KPIs: orders, revenue, AOV, unique customers, order-type split (partitioned by `order_date`) |
| `d_customer_360` | Per-customer profile: lifetime spend, AOV, **loyalty tier** (Bronze → Platinum), favourite restaurant and dish (window functions), review behaviour, `is_vip`, **`is_at_risk`** (no order in 90+ days) |
| `d_restaurant_reviews` | Per-restaurant rating distribution and sentiment counts |

Full schemas: [silver_schemas.md](projects/databricks-e2e-project/00_synthetic_data/sql/silver_schemas.md) · [gold_schemas.md](projects/databricks-e2e-project/00_synthetic_data/sql/gold_schemas.md)

---

## Key Engineering Highlights

- **Streaming plus batch in one pipeline:** live Event Hub orders and the historical backfill both land in `01_bronze.orders`, so downstream logic is written once.
- **Change Data Capture:** SQL Server Change Tracking/CDC combined with Lakeflow Connect means an `UPDATE` or `INSERT` in Azure SQL flows through to the Lakehouse without custom merge code (see the test statements in [commands_used.md](projects/databricks-e2e-project/commands_used.md)).
- **Declarative data quality:** rules live next to the transformation code rather than in separate validation jobs.
- **LLM enrichment in SQL:** unstructured review text becomes structured, queryable columns inside a streaming table.
- **Semi-structured data handling:** nested JSON order items are parsed with explicit schemas (`from_json`) and flattened with `explode`.
- **Analytical SQL patterns:** `row_number()` window functions for "favourite" logic, and conditional aggregation for distributions.
- **Cost control:** the ingestion gateway runs under a minimal compute policy (Databricks CLI command in `commands_used.md`).
- **Observability:** pipeline event logs are queried with `event_log()` to inspect flow progress and planning information.

---

## Dashboards

Built with **Databricks AI/BI Dashboards** directly on the `03_gold` and `02_silver` tables. There is no separate BI tool and no data export. One dashboard has two pages, each filtered by date range or restaurant.

### Restaurant Chain Performance

![Restaurant Chain Performance dashboard: KPI tiles, daily orders and AOV trend, top 10 items, orders by day of week](docs/images/dashboard-chain-performance-1.jpeg)
*Chain Performance (1/2): headline KPIs, daily trend, best sellers and weekly order pattern (date range Jan 2025 – Sep 2026).*

![Restaurant Chain Performance dashboard: day/hour heatmap, revenue by order type, revenue by food category](docs/images/dashboard-chain-performance-2.jpeg)
*Chain Performance (2/2): when customers order, and where revenue comes from.*

| KPI / visual | What it shows |
|---|---|
| **Total Orders** | 7.39k orders in the selected period |
| **Total Revenue** | AED 1.32M |
| **Active Customers** | 500 (with 436 unique ordering customers) |
| **AOV (Average Order Value)** | AED 178.29, plotted daily alongside order count |
| **Top 10 Selling Items** | Best sellers ranked by **Total Qty Sold** |
| **Order Volume by Day of Week** | Weekly demand pattern (Wednesday is the peak) |
| **Hourly Heatmap (day × hour)** | Peak ordering hours, 10:00–22:00, by weekday |
| **Revenue by Order Type** | Dine-in vs takeaway vs delivery |
| **Revenue by Food Category** | Share by category (Main Course ≈ 55%) |

### Customer Reviews

![Customer Reviews dashboard: review KPIs, sentiment trend, rating distribution, AI-detected issue counts, recent positive and negative reviews](docs/images/dashboard-customer-reviews.jpeg)
*Customer Reviews: what customers say, classified by an LLM (`ai_query()`) inside the pipeline. Shown: 78 reviews, average rating 4.06; sentiment 58 positive / 5 neutral / 15 negative; issues flagged: 32 food quality, 9 delivery, 3 pricing, 2 portion size.*

| KPI / visual | What it shows |
|---|---|
| **Sentiment Counts** | Positive / neutral / negative review totals, classified by the LLM in `fact_reviews` |
| **Rating Distribution** | Number of 1★ to 5★ reviews |
| **AI-Detected Issues** | Reviews flagged by `ai_query()` for **delivery**, **food quality**, **portion size** and **pricing**, each with a short AI-generated reason |

Full metric list: [dashboard_metrics.md](projects/databricks-e2e-project/dashboard_metrics.md).

---

## Repository Structure

```
.
├── projects/databricks-e2e-project/
│   ├── 00_synthetic_data/              # Source-data generation and Azure SQL setup
│   │   ├── 00_sql_db.py                #   restaurants, menu items, customers
│   │   ├── 01_historical_orders.py     #   ~8,000 historical orders (6 months)
│   │   ├── 02_reviews.py               #   rating-weighted customer reviews
│   │   ├── 03_run.py                   #   runs 00 → 02 in order
│   │   ├── 04_eventhub_orders.py       #   real-time order producer → Event Hubs
│   │   ├── data/                       #   sample CSV outputs
│   │   └── sql/                        #   Azure SQL DDL + CDC setup, layer schemas
│   ├── 01_pipelines/
│   │   ├── pipeline_ingest_eventhub.py # Event Hubs (Kafka) → 01_bronze.orders
│   │   └── pipeline_bronze_to_gold/
│   │       ├── silver/                 # fact_orders, fact_order_items, fact_reviews
│   │       └── gold/                   # d_sales_summary, d_customer_360, d_restaurant_reviews
│   ├── diagrams/
│   ├── commands_used.md                # Databricks CLI, CDC tests, event-log queries
│   └── dashboard_metrics.md
├── delta_lake/                         # Delta Lake deep-dive notebooks (see below)
├── requirements.txt
└── .env.example
```

---

## How to Run

### Prerequisites
- Azure subscription: **Azure SQL Database** and an **Event Hubs** namespace (Standard tier or higher for the Kafka endpoint)
- **Databricks workspace** with Unity Catalog enabled
- Python 3.10+

### 1. Generate source data
```bash
pip install -r requirements.txt
cd projects/databricks-e2e-project/00_synthetic_data
python 03_run.py          # writes CSVs to ./data
```

### 2. Set up Azure SQL
Run [`sql/azuresqldatabase_setup.sql`](projects/databricks-e2e-project/00_synthetic_data/sql/azuresqldatabase_setup.sql) to create the tables and enable Change Tracking/CDC, run the Databricks [utility script](projects/databricks-e2e-project/00_synthetic_data/sql/utility_script.sql), then load the CSVs.

### 3. Configure Databricks
1. Create a catalog with schemas `00_landing`, `01_bronze`, `02_silver` and `03_gold`.
2. Create a **Lakeflow Connect** SQL Server connection and ingestion pipeline into `01_bronze`.
3. Create a pipeline from `pipeline_ingest_eventhub.py` with configuration keys `eh.namespace`, `eh.name` and `eh.connectionString`. Store the connection string in a **Databricks secret scope** rather than in plain text.
4. Create a pipeline from the `pipeline_bronze_to_gold/` folder.

### 4. Stream live orders
```bash
cp ../../../.env.example .env      # fill in EVENTHUB_CONNECTION_STRING and EVENTHUB_NAME
python 04_eventhub_orders.py       # sends 1 order every 3 seconds
```

### 5. Build dashboards
Create a Databricks AI/BI Dashboard on the `03_gold` tables.

---

## Delta Lake Notebooks

The `delta_lake/` folder contains hands-on notebooks I worked through to understand the storage layer this project is built on:

| # | Topic |
|---|---|
| 00 | DML operations on Delta tables |
| 01 | Time travel and versioning |
| 02–03 | Schema validation and schema evolution |
| 04 | Converting Parquet to Delta |
| 05 | Deletion vectors |
| 06 | Shallow and deep clones |
| 07 | `OPTIMIZE` and `VACUUM` |
| 08 | Z-ORDER |
| 09 | Liquid clustering |

---

## Possible Enhancements

- Orchestrate both pipelines with **Lakeflow Jobs** and add alerting on expectation failures
- **SCD Type 2** history for `dim_customers` with `AUTO CDC` / `APPLY CHANGES`
- Unit tests for transformation logic with `pytest` and a local Spark session
- CI/CD deployment with **Databricks Asset Bundles** and GitHub Actions
- Row-level security / column masking on customer PII (email, phone) in Unity Catalog

---

## Acknowledgements

Built while following the [Databricks Masterclass](https://github.com/afaqueahmad7117/databricks-masterclass) by Afaque Ahmad. I deployed and ran the full pipeline on my own Azure and Databricks environment.
