# Road Accident Data Engineering Pipeline

A Python-based **batch ETL pipeline** that extracts road accident data from CSV files, cleans and validates records using Pandas, and loads structured data into PostgreSQL using a star schema.

The pipeline supports chunk-based processing, rejected-record tracking, database loading, analytical SQL queries, and ETL execution logging.

## 1. Project Overview

The goal of this project is to build a simple and reliable data pipeline that converts raw road accident data into structured data suitable for analysis.

The pipeline:
- Extracts CSV data in chunks.
- Cleans and transforms records using Pandas.
- Validates records using predefined data quality rules.
- Separates valid and rejected records.
- Loads valid records into PostgreSQL.
- Maintains ETL execution logs.
- Supports analytical SQL queries.

## 2. Architecture

```text
             CSV File
                |
                v
       Python / Pandas
        Chunk Extraction
                |
                v
       Data Cleaning and
          Validation
                |
          +-----+-----+
          |           |
          v           v
      Valid Rows   Rejected Rows
          |           |
          v           v
    PostgreSQL    rejected_rows
    Star Schema
          |
    +-----+------+
    |            |
    v            v
 Fact Table   Dimension Tables
    |
    v
 Analytical SQL Queries

 Pipeline Execution
        |
        v
   etl_run_log
```

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | ETL pipeline development |
| Pandas | Data extraction, cleaning and transformation |
| PostgreSQL | Relational database and data storage |
| SQLAlchemy | Python-to-database connectivity |
| Psycopg2 | PostgreSQL database driver |
| Docker | Database containerization |
| Docker Compose | PostgreSQL environment setup |
| Pytest | Automated testing |
| SQL | Analytical queries |

## 4. Database Design

The project uses a simple star schema consisting of one fact table and three dimension tables.

### Fact table

- `fact_accident`: Stores accident records, casualties, vehicles involved and references to dimension tables.

### Dimension tables

- `dim_date`: Stores accident date and calendar attributes.
- `dim_location`: Stores normalized location names.
- `dim_severity`: Stores accident severity categories.

### Operational tables

- `rejected_rows`: Stores invalid or duplicate records with rejection reasons and original CSV row numbers.
- `etl_run_log`: Tracks pipeline executions, status, records processed and errors.

## 5. Project Structure

```text
road_accident_etl/
│
├── data/
│   └── road_accidents.csv
│
├── sql/
│   └── analytics.sql
│
├── tests/
│   └── test_cleaning.py
│
├── pipeline.py
├── schema.sql
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## 6. Requirements

- Python 3.10 or above
- Docker Desktop
- Docker Compose
- Git (for version control)

## 7. Setup Instructions

### Step 1: Clone the repository

```bash
git clone YOUR_GITHUB_REPOSITORY_URL
cd road_accident_etl
```

### Step 2: Create a virtual environment

Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

### Step 3: Install dependencies

```powershell
python -m pip install -r requirements.txt
```

### Step 4: Configure environment variables

```powershell
Copy-Item .env.example .env
```

Configure `.env`:

```env
DB_HOST=localhost
DB_PORT=5433
DB_NAME=road_accidents
DB_USER=etl_user
DB_PASSWORD=etl_password
CHUNK_SIZE=5000
```

### Step 5: Start PostgreSQL using Docker

```powershell
docker compose up -d
```

Check the container:

```powershell
docker compose ps
```

Wait until PostgreSQL reports a healthy status.

## 8. Execute the ETL Pipeline

Run:

```powershell
python pipeline.py data/road_accidents.csv
```

The pipeline performs the following operations:

1. Reads CSV data in chunks.
2. Cleans and validates the records.
3. Separates valid and rejected records.
4. Loads valid records into PostgreSQL.
5. Stores rejected records with reasons.
6. Updates the ETL execution log.

### Sample execution result

```text
{
    'run_id': 2,
    'rows_read': 11,
    'rows_loaded': 6,
    'rows_rejected': 5,
    'status': 'SUCCESS'
}
```

The sample dataset contains 11 input records, of which 6 are valid and 5 are rejected.

## 9. Data Validation Rules

The pipeline applies the following validation rules:

- All required CSV columns must be present.
- Accident ID cannot be empty.
- Accident date must be valid.
- Location cannot be empty.
- Severity cannot be empty.
- Casualties must be zero or greater.
- Vehicles involved must be greater than zero.
- Duplicate accident IDs within the same input chunk are rejected after the first occurrence.

Rejected records are stored with their original CSV row numbers and rejection reasons.

## 10. Analytical SQL Queries

The project includes SQL queries in `sql/analytics.sql` for:

1. Accident counts by severity.
2. Monthly accident and casualty totals.
3. Ranking locations by accident count within each severity using CTEs and `DENSE_RANK()`.
4. Checking duplicate accident IDs.
5. Viewing pipeline execution history.

Execute the queries:

```powershell
docker cp sql/analytics.sql road_accident_postgres:/tmp/analytics.sql

docker exec road_accident_postgres psql -U etl_user -d road_accidents -f /tmp/analytics.sql
```

## 11. Testing

Run automated tests using:

```powershell
python -m pytest -v
```

Current verified result:

```text
2 passed
```

The tests cover:
- Separation of valid and invalid records.
- Rejection of negative casualty values.

## 12. Idempotency

The fact table uses `accident_id` as its primary key.

PostgreSQL `ON CONFLICT (accident_id) DO UPDATE` ensures that repeated pipeline executions update existing accident records instead of inserting duplicate fact records.

The rejected-row table maintains an execution history and may contain repeated rejected records across different runs.

## 13. Important Implementation Notes and Limitations

- The included sample dataset is synthetic and contains only 11 records.
- Chunk-based CSV reading helps reduce memory consumption.
- Duplicate detection in Pandas is performed within each chunk.
- Duplicate IDs occurring across different chunks are handled by the fact-table primary key and UPSERT operation; a later record can update an earlier record.
- Dimension lookups are currently performed row by row and can be optimized for larger datasets.
- Rejected records are appended on each execution.
- The project does not currently include workflow orchestration, streaming, cloud deployment or production monitoring.

## 14. Future Enhancements

- Optimize database loading using bulk operations.
- Add incremental data processing.
- Introduce workflow orchestration using Apache Airflow.
- Deploy the pipeline using AWS or Azure services.
- Add more comprehensive integration tests.
- Improve logging, monitoring and failure recovery.

## 15. Project Outcome

The project demonstrates a complete working batch ETL workflow using Python, Pandas and PostgreSQL.

It provides practical experience with data extraction, transformation, validation, relational database design, SQL analytics, Docker-based database setup and automated testing.