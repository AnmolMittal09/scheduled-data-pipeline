# Scheduled Data Pipeline — Task A

**Author:** Anmol Mittal

## 1. Project Overview

An automated ETL pipeline that extracts synthetic sales
data from PostgreSQL, transforms it using PySpark,
and stores the results in Parquet format.

Apache Airflow orchestrates the pipeline daily at
9:00 AM IST.

## 2. Architecture

```mermaid
flowchart TD
    A[Airflow Scheduler] --> B[LocalExecutor]
    B --> C[BashOperator]
    C --> D[run_pipeline.sh]
    D --> E[PySpark Extraction]
    P[PostgreSQL Docker Container] -->|JDBC| E
    E --> F[Raw Parquet]
    F --> G[PySpark Transformation]
    G --> H[Processed Parquet]
```

## 3. Technology Stack

| Technology | Version |
|---|---|
| Operating System | Fedora Linux |
| Python | 3.12.16 |
| Java Temurin | 17.0.21.1 |
| Apache Airflow | 3.4.0 |
| Apache Spark / PySpark | 4.0.1 |
| PostgreSQL | 16 |
| Docker | 29.10.1 |
| PostgreSQL JDBC | 42.7.8 |
| psycopg2-binary | 2.9.13 |

## 4. Project Structure

```text
scheduled-data-pipeline/
├── dags/
│   └── scheduled_data_pipeline.py
├── scripts/
│   ├── setup_env.sh
│   ├── generate_data.py
│   ├── extract_data.py
│   ├── transform_data.py
│   └── run_pipeline.sh
├── sql/
│   └── schema.sql
├── docs/
├── screenshots/
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

## 5. Installation and Setup

### 5.1 Prerequisites

Install Python 3.12, Docker, Git, curl and Java 17.

Clone this repository into the home directory using
the folder name scheduled-data-pipeline.

```bash
cd ~/scheduled-data-pipeline
```

### 5.2 Python Environment

```bash
python3.12 -m venv .venv-airflow
source .venv-airflow/bin/activate
pip install -r requirements.txt
```

### 5.3 Java Configuration

Download and extract Eclipse Temurin JDK 17 from:

https://adoptium.net/

Place the extracted JDK in:

```text
java/temurin-17/
```

Ensure java/temurin-17/bin/java exists.

### 5.4 JDBC Driver

```bash
mkdir -p jars

curl -fL \
https://jdbc.postgresql.org/download/postgresql-42.7.8.jar \
-o jars/postgresql-42.7.8.jar
```

### 5.5 Environment Configuration

```bash
source scripts/setup_env.sh

read -rsp "Database password: " DB_PASSWORD
echo
export DB_PASSWORD
```

The .env.example file documents the required database
configuration. It does not contain actual credentials.

### 5.6 PostgreSQL Container

For a fresh installation, start Docker:

```bash
sudo systemctl enable --now docker
```

Create the database container:

```bash
export POSTGRES_PASSWORD="$DB_PASSWORD"

sudo --preserve-env=POSTGRES_PASSWORD docker run -d \
  --name pipeline-postgres \
  -e POSTGRES_DB=pipeline_db \
  -e POSTGRES_USER=pipeline_user \
  -e POSTGRES_PASSWORD \
  -p 127.0.0.1:5432:5432 \
  -v pipeline_pgdata:/var/lib/postgresql/data \
  postgres:16

unset POSTGRES_PASSWORD
```

If the container already exists, start it instead:

```bash
sudo docker start pipeline-postgres
```

Verify database readiness:

```bash
sudo docker exec pipeline-postgres pg_isready
```

### 5.7 Database Schema and Synthetic Data

```bash
sudo docker exec -i pipeline-postgres \
psql -v ON_ERROR_STOP=1 \
-U pipeline_user -d pipeline_db < sql/schema.sql

python scripts/generate_data.py
```

Expected source records:

| Table | Records |
|---|---:|
| Customers | 1000 |
| Products | 500 |
| Orders | 5000 |

## 6. Pipeline Execution

### 6.1 Manual Execution

```bash
bash scripts/run_pipeline.sh "$(date +%F)" 0
```

The first argument specifies the batch date.
The second argument specifies the optional hold duration.

### 6.2 Airflow Execution

```bash
export AIRFLOW__CORE__EXECUTOR=LocalExecutor

airflow db migrate
airflow standalone
```

Open the Airflow UI:

http://localhost:8080

Use the locally generated login credentials.

Enable and trigger scheduled_data_pipeline.

## 7. Pipeline Configuration

| Parameter | Value |
|---|---|
| Schedule | Daily at 9 AM IST |
| Cron expression | 0 9 * * * |
| Airflow executor | LocalExecutor |
| Spark master | local[2] |
| Driver heap | 1 GB |
| Initial shuffle partitions | 4 |
| Retries | 2 |
| Retry delay | 1 minute |
| Task timeout | 15 minutes |
| Maximum active DAG runs | 1 |
| Catchup | Disabled |
| Output format | Parquet |
| Compression | Snappy |
| Write mode | Overwrite |

## 8. Output Datasets

Raw datasets:

- customers
- products
- orders

Processed datasets:

- enriched_orders
- city_sales
- category_sales
- monthly_sales
- product_sales
- sales_summary

Outputs are organized by batch date under data/raw
and data/processed.

## 9. Verified Results

| Metric | Result |
|---|---:|
| Total orders | 5000 |
| Unique customers | 997 |
| Total units sold | 27829 |
| Total revenue | 71345041.78 |
| Average order value | 14269.01 |

All values are based on synthetic data.

## 10. Testing and Validation

- Six successful Airflow DAG runs observed.
- Two scheduled and four manual runs.
- Automatic retry successfully verified.
- Same-date rerun successfully verified.
- All six processed datasets passed schema and
  bidirectional record comparisons.
- Linux process hierarchy captured and labelled.
- SparkSession shutdown observed in successful runs.

The scheduled runs started later than their configured
9 AM IST scheduling boundary.

Idempotency was verified for unchanged source data.
Physical Parquet file equality is not required.

## 11. Process Tree Analysis

Trigger the DAG with the following configuration:

```json
{"hold_seconds": 120}
```

During transformation, identify the Python process:

```bash
pgrep -af '[t]ransform_data.py'
```

Capture the process hierarchy using the actual Python PID:

```bash
mkdir -p logs
pstree -aps PYTHON_PID | tee logs/process_tree.txt
```

Replace PYTHON_PID with the observed process ID.

Refer to:

- docs/process_tree.txt
- docs/process_tree_labelled.md

## 12. Security and Error Handling

- Database passwords are read from environment variables.
- Python exceptions are logged and re-raised.
- Bash set -e propagates command failures.
- Airflow retries failed pipeline executions.
- Generated datasets, runtime files, credentials and
  local dependencies are excluded from version control.

## 13. Documentation and Evidence

The docs directory contains technical documentation
and process tree analysis.

The screenshots directory contains successful Airflow
execution evidence.

## 14. Conclusion

The project demonstrates local ETL orchestration,
database connectivity, Spark processing, Parquet
storage, failure recovery and repeatable batch execution.
