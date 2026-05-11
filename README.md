# 🚀 Astro Airflow Pipelines

> A complete, production-ready data pipeline that extracts CSV data, applies transformation logic, and loads it into PostgreSQL — orchestrated end-to-end with Apache Airflow and the Astro CLI.

---

## 📌 Overview

This project implements a fully orchestrated ETL pipeline built on **Apache Airflow** (via the **Astro CLI**). It reads structured data from **CSV files**, applies transformation and validation logic, and loads the results into a **PostgreSQL** database using an **incremental loading strategy** to avoid redundant ingestion. Pipeline runs are fully tracked with structured logging for observability.

---

## 🏗️ Pipeline Architecture

```
┌─────────────┐
│  CSV Files  │
└──────┬──────┘
       ▼
┌──────────────────┐
│  Extract Task    │  Read & parse CSV files
└──────┬───────────┘
       ▼
┌──────────────────┐
│ Transform Task   │  Clean, validate & shape data
└──────┬───────────┘
       ▼
┌──────────────────┐
│  Incremental     │  Load only new/changed records
│  Load to PG      │  via watermark + upsert logic
└──────┬───────────┘
       ▼
┌──────────────────┐
│  Logging &       │  Structured run-level monitoring
│  Monitoring      │
└──────────────────┘
```

---

## ✨ Features

- **CSV extraction** — reads and parses flat files with configurable column mapping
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
| Data Source | CSV files |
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
│   ├── extract.py           # CSV reading and parsing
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

