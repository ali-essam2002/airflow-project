# 🚀 Astro Airflow Pipelines

> A complete, production-ready data pipeline that extracts data from both CSV files and a REST API, applies transformation and validation logic, and loads the results into PostgreSQL — orchestrated end-to-end with Apache Airflow and the Astro CLI.

---

## 📌 Overview

This project implements a fully orchestrated ETL pipeline built on **Apache Airflow** (via the **Astro CLI**). It extracts data from two sources — a local **CSV file** (`retail_sales.csv`) and the **DummyJSON REST API** (`dummyjson.com/products`) — applies transformation and validation logic, and loads the results into a **PostgreSQL** database using an **incremental loading strategy** to avoid redundant ingestion. The API extractor includes automatic retry logic with exponential backoff for resilient HTTP requests. Pipeline runs are fully tracked with structured logging for observability.

---

## 🏗️ Pipeline Architecture

```
┌─────────────────┐       ┌───────────────────────┐
│   CSV File      │       │  DummyJSON REST API   │
│ retail_sales.csv│       │ dummyjson.com/products│
└────────┬────────┘       └──────────┬────────────┘
         │                           │
         │    (with retry + backoff) │
         └──────────────┬────────────┘
                        ▼
              ┌──────────────────┐
              │  Extract Tasks   │  extract.py
              └────────┬─────────┘
                       ▼
              ┌──────────────────┐
              │ Transform Task   │  transform.py
              └────────┬─────────┘
                       ▼
              ┌──────────────────┐
              │  Validate Task   │  validate.py
              └────────┬─────────┘
                       ▼
              ┌──────────────────┐
              │ Incremental Load │  load_postgre.py
              │   to PostgreSQL  │  upsert + watermark
              └────────┬─────────┘
                       ▼
              ┌──────────────────┐
              │   Logging &      │  Structured monitoring
              │   Monitoring     │
              └──────────────────┘
```

---

## ✨ Features

- **Dual-source extraction** — ingests from a local CSV file (`retail_sales.csv`) and the DummyJSON REST API (`/products` endpoint)
- **Resilient HTTP requests** — API extractor uses `requests` with automatic retry (5 attempts, exponential backoff) and a custom User-Agent header
- **Validation layer** — dedicated `validate.py` step checks data quality before loading
- **Incremental loading** — watermark-based logic loads only new records, preventing full reloads
- **PostgreSQL integration** — structured target tables with upsert (INSERT ... ON CONFLICT) patterns
- **DAG orchestration** — modular Airflow DAG with clear task dependencies and scheduling
- **Observability** — structured Python logging with per-task record counts and run metadata
- **Astro CLI ready** — runs locally with a single command; deployable to Astronomer Cloud

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| Orchestration | Apache Airflow 2.x |
| Local Runtime | Astro CLI (Astronomer) |
| Data Sources | CSV file, REST API (DummyJSON) |
| HTTP Client | Python `requests` + `urllib3` Retry |
| Target Database | PostgreSQL |
| Containerization | Docker |
| Monitoring | Python logging |

---

## 📁 Project Structure

```
astro-airflow-pipelines/
├── dags/                    # Airflow DAG definitions
│   └── retail_etl_dag.py    # Main ETL DAG
├── include/                 # Shared logic and utilities
│   ├── data/                # Source data files
│   │   └── retail_sales.csv # Raw retail sales dataset
│   ├── extract.py           # CSV & REST API extraction with retry logic
│   ├── transform.py         # Data cleaning and shaping
│   ├── validate.py          # Data quality checks
│   └── load_postgre.py      # PostgreSQL loading & upsert
├── tests/                   # Unit tests
├── .astro/                  # Astro CLI project config
├── Dockerfile               # Custom Airflow image
├── requirements.txt         # Python dependencies
└── README.md
```

---

## ⚡ Getting Started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- [Astro CLI](https://docs.astronomer.io/astro/cli/install-cli)
- A running PostgreSQL instance (local or remote)

### 1. Clone the repository

```bash
git clone https://github.com/ali-essam2002/astro-airflow-pipelines.git
cd astro-airflow-pipelines
```

### 2. Configure environment variables

Create a `.env` file at the project root:

```env
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=your_database
POSTGRES_USER=your_user
POSTGRES_PASSWORD=your_password
```

### 3. Start the local Airflow environment

```bash
astro dev start
```

The Airflow UI will be available at **http://localhost:8080**  
Default credentials: `admin` / `admin`

### 4. Set up PostgreSQL inside Docker

Once the Astro environment is running, configure the PostgreSQL container:

```bash
# Access the PostgreSQL container
docker exec -it airflow_6d7b1c-postgres-1 bash

# Connect as the default postgres superuser
psql -U postgres
```

Run the following SQL to create the Airflow user and database:

```sql
-- Create the airflow user
CREATE USER airflow WITH PASSWORD 'airflow';

-- Grant database creation privilege
ALTER USER airflow CREATEDB;

-- Create the airflow database
CREATE DATABASE airflow OWNER airflow;

-- Grant full privileges
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;

-- Verify users
\du

-- Exit
\q
```

Then reconnect as the `airflow` user to verify:

```bash
psql -U airflow -d airflow
```

### 5. Add the PostgreSQL connection in Airflow

In the Airflow UI, go to **Admin → Connections** and create:

| Field | Value |
|---|---|
| Conn ID | `postgres_default` |
| Conn Type | `Postgres` |
| Host / Port / Schema | from your `.env` |

### 6. Drop your CSV file and trigger the DAG

Place your source CSV in the configured input directory, then trigger via UI or CLI:

```bash
astro dev run dags trigger retail_etl_dag
```

---

## 🗄️ Database Schema

The pipeline loads into a **`retail_dw`** PostgreSQL database with two tables:

### `dim_products`
Stores the product dimension — one row per product.

| Column | Type | Description |
|---|---|---|
| `product_id` | INT | Primary key |
| `title` | VARCHAR | Product name |
| `category` | VARCHAR | Product category (beauty, fragrances, furniture, groceries, …) |
| `price` | NUMERIC | Unit price |
| `quantity` | INT | Available quantity |

**Sample data:**
```
 product_id |                   title                   |  category  |  price
------------+-------------------------------------------+------------+---------
          1 | Essence Mascara Lash Princess             | beauty     |    9.99
          6 | Calvin Klein CK One                       | fragrances |   49.99
         11 | Annibale Colombo Bed                      | furniture  | 1899.99
         16 | Apple                                     | groceries  |    1.99
```

---

### `fact_sales`
Stores transactional sales records — one row per sale.

| Column | Type | Description |
|---|---|---|
| `sale_id` | INT | Primary key |
| `product_id` | INT | FK → `dim_products.product_id` |
| `customer_id` | INT | Customer identifier |
| `quantity` | INT | Units sold |
| `price` | NUMERIC | Sale price |
| `sale_date` | DATE | Date of transaction |

**Sample data:**
```
 sale_id | product_id | customer_id | quantity | price | sale_date
---------+------------+-------------+----------+-------+------------
       1 |        101 |        1001 |        2 | 300.0 | 2025-01-01
       2 |        102 |        1002 |        1 | 150.0 | 2025-01-02
       3 |        103 |        1003 |        5 | 200.0 | 2025-01-03
```

---

## 🔄 Incremental Load Logic

The pipeline uses a **high-watermark pattern**:

1. On each run, the last successfully loaded record ID or timestamp is read from a control table
2. Only records newer than the watermark are extracted from the CSV
3. Data is upserted into the target table — no duplicates, no full reloads
4. The watermark is updated after a successful run

This makes the pipeline **idempotent** — safe to re-run after failures without side effects.

---

## 📊 Monitoring & Logging

Each task emits structured log entries capturing:

- Rows extracted and rows loaded per run
- Watermark values before and after each execution
- Skipped or duplicate record counts
- Full error tracebacks on failure

Logs are viewable in the Airflow task log panel or via container stdout.

---

## 👤 Author

**Ali Essam**  

[![GitHub](https://img.shields.io/badge/GitHub-ali--essam2002-181717?style=flat&logo=github)](https://github.com/ali-essam2002)
