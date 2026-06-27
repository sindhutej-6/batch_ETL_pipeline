# Batch ETL Pipeline with Spark, Airflow, and MinIO

This project implements an end-to-end, orchestrated batch ETL pipeline utilizing the Medallion Data Lake Architecture. It leverages the modern data stack: Apache Airflow (orchestration), Apache Spark (distributed processing), MinIO (S3-compatible data lake), PostgreSQL (data warehouse), and Streamlit (visualization).

## Architecture

The pipeline processes synthetic event data through three distinct layers:
1.  **Bronze (Raw):** Landing zone for unoptimized JSON events generated via a programmatic script.
2.  **Silver (Cleaned):** Data is processed using PySpark, schema is enforced, bad records filtered, and written as partitioned Parquet files (`event_date`).
3.  **Gold (Aggregated):** Business-level metrics (e.g., total events, revenue) are aggregated via PySpark and stored as Parquet.
4.  **Serving:** The Gold data is idempotently loaded (UPSERT) into PostgreSQL, where it powers a real-time Streamlit dashboard.

```mermaid
graph TD
    A[Data Generator Script] -->|boto3 upload| B(MinIO Bronze Bucket: JSON)
    B -->|PySpark Job 1| C(MinIO Silver Bucket: Partitioned Parquet)
    C -->|PySpark Job 2| D(MinIO Gold Bucket: Aggregated Parquet)
    D -->|Pandas UPSERT| E[(PostgreSQL Data Warehouse)]
    E -->|SQL Query| F[Streamlit Dashboard]
    
    Z[Airflow Scheduler] -.->|Triggers & Monitors| A
    Z -.->|Triggers| B
    Z -.->|Data Quality Check| C
    Z -.->|Triggers| D
```

## Infrastructure Setup (Docker Compose)

The entire environment is containerized. It includes:
- PostgreSQL (Airflow backend + Data Warehouse)
- MinIO (Object Storage)
- Apache Spark (Master & Worker nodes)
- Apache Airflow (Init, Webserver, Scheduler)
- Streamlit

### Prerequisites
- Docker Engine & Docker Compose
- Minimum 8GB RAM allocated to Docker.

### Getting Started
1. Clone the repository and navigate to the root directory.
2. Ensure you have an `.env` file based on `.env.example`.
3. Start the infrastructure:
   ```bash
   docker compose up -d
   ```
4. Verify all containers are healthy (`docker ps`).

## Services and Access
- **Airflow UI**: `http://localhost:8080` (Default user/pass: admin/admin)
- **MinIO Console**: `http://localhost:9001` (Default user/pass: minioadmin/minioadmin)
- **Spark Master UI**: `http://localhost:8081`
- **Streamlit Dashboard**: `http://localhost:8501`

## Validation Commands & Steps

1. **Verify Buckets:** Open MinIO (`http://localhost:9001`) and confirm `bronze`, `silver`, and `gold` buckets were created automatically.
2. **Trigger Pipeline:** 
   - Open Airflow UI (`http://localhost:8080`).
   - Unpause and manually trigger the `batch_etl_pipeline` DAG.
3. **Monitor Execution:**
   - Watch the DAG tasks succeed.
   - You can verify the intermediate outputs by checking MinIO buckets.
4. **View Results:**
   - Open Streamlit (`http://localhost:8501`) to view the interactive business metrics dashboard.

## Security Note
All database and MinIO credentials are dynamically pulled from environment variables. There are no hardcoded secrets in the DAGs or Spark jobs.
