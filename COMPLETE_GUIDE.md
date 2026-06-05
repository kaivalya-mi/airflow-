# DBT Ingestion System – Complete Guide

## 📋 What This System Is

This is a **production-grade, real-time data ingestion and transformation platform** built with modern data stack tools. It simulates real-time data sources (market prices, IoT sensors), ingests them into a data lake, and transforms them through a **Bronze → Silver → Gold medallion architecture** using dbt.

### Real-World Analogy

Think of it like a newspaper printing press:

- **Data Source** (WebSocket Producer) = reporters sending in stories
- **Raw Storage** (MinIO/Bronze) = incoming wire stories
- **Ingestion Service** = editorial assistant batching stories
- **Airflow** = print scheduler that runs transformations on a schedule
- **dbt** = reporters rewriting/combining stories into sections (Silver) and final articles (Gold)
- **Prometheus + Grafana** = quality control dashboard tracking everything

---

## 🏗️ Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│ 1. DATA GENERATION                                              │
│    WebSocket Producer (port 8765)                              │
│    ├─ Synthetic market prices (BTC, ETH, SOL, etc.)            │
│    └─ IoT sensor readings (temperature, humidity, etc.)        │
└──────────────────────┬──────────────────────────────────────────┘
                       │ WebSocket connection
                       ▼
┌─────────────────────────────────────────────────────────────────┐
│ 2. DATA BUFFERING & INGESTION                                  │
│    Ingestion Service (port 9091 metrics)                       │
│    ├─ Buffers records in memory                                │
│    ├─ Every 30s or 1000 records: FLUSH                         │
│    └─ Writes NDJSON files to MinIO                             │
└──────────────────────┬──────────────────────────────────────────┘
                       │ NDJSON files
                       ▼
┌─────────────────────────────────────────────────────────────────┐
│ 3. BRONZE LAYER (Raw/Staging)                                  │
│    MinIO S3-Compatible Storage (port 9001)                     │
│    └─ Partitioned by: event_type / date / hour                 │
└──────────────────────┬──────────────────────────────────────────┘
                       │ Every 5 minutes
                       ▼
┌─────────────────────────────────────────────────────────────────┐
│ 4. AIRFLOW ORCHESTRATION (port 8080)                           │
│    ┌────────────────────────────────────────────────────────┐  │
│    │ ingestion_pipeline DAG (runs every 5 min)              │  │
│    ├─ Task 1: Check MinIO health                            │  │
│    ├─ Task 2: Load new files from MinIO → Postgres Bronze   │  │
│    ├─ Tasks 3-4: dbt run + test → Bronze views             │  │
│    ├─ Tasks 5-6: dbt run + test → Silver incremental models│  │
│    ├─ Tasks 7-8: dbt run + test → Gold aggregate tables    │  │
│    ├─ Task 9: Record pipeline metrics                       │  │
│    └─ Task 10: Notify on failure (if needed)                │  │
│                                                             │  │
│    Scheduler: Runs on schedule (CeleryExecutor)             │  │
│    Workers: Process tasks in parallel (CeleryExecutor)      │  │
│    Triggerer: Handles deferrable operators                  │  │
│    Flower UI: Monitor Celery tasks (port 5555)              │  │
│    Redis: Message broker + result backend                   │  │
└──────────────────────┬──────────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────────┐
│ 5. DATABASE TRANSFORMATION (PostgreSQL, port 5432)             │
│    ┌────────────────────────────────────────────────────────┐  │
│    │ BRONZE SCHEMA (External table views)                   │  │
│    │ ├─ raw_market_ticks                                    │  │
│    │ └─ raw_sensor_readings                                 │  │
│    │                                                        │  │
│    │ SILVER SCHEMA (Cleansed, deduplicated, incremental)   │  │
│    │ ├─ market_ticks_dedup                                  │  │
│    │ ├─ market_ticks_enriched                               │  │
│    │ ├─ sensor_readings_dedup                               │  │
│    │ └─ sensor_readings_enriched                            │  │
│    │                                                        │  │
│    │ GOLD SCHEMA (Business-level aggregates)                │  │
│    │ ├─ market_ohlcv_hourly (OHLC candlesticks)            │  │
│    │ └─ sensor_health_hourly (aggregated metrics)           │  │
│    │                                                        │  │
│    │ AUDIT SCHEMA                                           │  │
│    │ └─ pipeline_runs (tracks each run's metrics)          │  │
│    └────────────────────────────────────────────────────────┘  │
└──────────────────────┬──────────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────────┐
│ 6. OBSERVABILITY & DASHBOARDS                                  │
│    Prometheus (port 9090): Scrapes metrics                    │
│    ├─ Ingestion service metrics (records/sec, buffer size)    │
│    ├─ Airflow DAG metrics (task duration, failures)           │
│    └─ PostgreSQL metrics                                       │
│                                                             │  │
│    Grafana (port 3000): Dashboards for visualization         │  │
│    ├─ Real-time ingestion rates                              │  │
│    ├─ Data quality metrics                                   │  │
│    └─ Pipeline performance                                   │  │
└─────────────────────────────────────────────────────────────────┘
```

---

## 🔧 Services & Ports

| Service                | Docker Image           | Port(s)        | Purpose                                                          |
| ---------------------- | ---------------------- | -------------- | ---------------------------------------------------------------- |
| **websocket-producer** | Custom Python          | 8765           | Generates synthetic real-time data                               |
| **ingestion-service**  | Custom Python          | 9091 (metrics) | Buffers & flushes data to MinIO                                  |
| **postgres**           | postgres:16.4-alpine   | 5432           | Central database (Bronze/Silver/Gold schemas + Airflow metadata) |
| **redis**              | redis:7.2-alpine       | 6379           | Celery message broker for Airflow                                |
| **minio**              | minio/minio            | 9000, 9001     | S3-compatible object store (Bronze data lake)                    |
| **airflow-webserver**  | apache/airflow:2.9.2   | 8080           | Airflow UI for DAG management                                    |
| **airflow-scheduler**  | apache/airflow:2.9.2   | —              | Triggers DAG runs on schedule                                    |
| **airflow-worker**     | apache/airflow:2.9.2   | —              | Executes Airflow tasks                                           |
| **airflow-triggerer**  | apache/airflow:2.9.2   | —              | Handles deferrable async operators                               |
| **airflow-init**       | apache/airflow:2.9.2   | —              | One-shot initialization                                          |
| **flower**             | apache/airflow:2.9.2   | 5555           | Celery task monitor UI                                           |
| **dbt**                | Custom (tools profile) | —              | Runs during dbt tasks in Airflow DAG                             |
| **prometheus**         | prom/prometheus        | 9090           | Metrics scraper                                                  |
| **grafana**            | grafana/grafana        | 3000           | Visualization dashboard                                          |

---

## 📊 Data Flow Breakdown

### Phase 1: Real-Time Data Generation

```
producer.py (WebSocket Server)
├─ Generates market ticks every 500ms
│  ├─ 5 crypto symbols: BTC-USD, ETH-USD, SOL-USD, AVAX-USD, MATIC-USD
│  ├─ Price with realistic random walk
│  └─ Bid/Ask spread, volume, exchange
│
└─ Generates sensor readings every 500ms
   ├─ 20 IoT sensors (SENSOR-001 to SENSOR-020)
   ├─ Temperature, humidity, status
   └─ Timestamps, sensor location
```

### Phase 2: Ingestion & Buffering

```
ingestion.py (Ingestion Service)
├─ Connects to WebSocket producer
├─ Buffers incoming JSON records in memory
├─ Every 30 seconds OR 1000 records:
│  ├─ Partition by event_type (market_tick, sensor_reading)
│  ├─ Partition by date (YYYY-MM-DD)
│  ├─ Partition by hour (HH)
│  ├─ Convert to NDJSON format
│  └─ Upload to MinIO/bronze/{event_type}/{date}/{hour}/
│
└─ Prometheus metrics on :9091
   ├─ Records received
   ├─ Records flushed
   ├─ Flush errors
   └─ Current buffer size
```

### Phase 3: Airflow Orchestration (Every 5 Minutes)

```
ingestion_pipeline.py (DAG)
├─ Task 1: check_minio_health
│  └─ Ping MinIO API (quick health check)
│
├─ Task 2: load_bronze_to_postgres
│  ├─ List new NDJSON files from MinIO
│  ├─ Read and parse each file
│  └─ INSERT into Postgres bronze schema
│     ├─ bronze.raw_market_ticks
│     └─ bronze.raw_sensor_readings
│
├─ Task 3-4: dbt_run_bronze + dbt_test_bronze
│  ├─ dbt run --select bronze
│  │  └─ Create raw data views on top of bronze tables
│  └─ dbt test --select bronze
│     └─ Validate data quality (schema, nulls, unique constraints)
│
├─ Task 5-6: dbt_run_silver + dbt_test_silver
│  ├─ dbt run --select silver --vars lookback_days=3
│  │  ├─ Incremental models (only process new/updated records)
│  │  ├─ Deduplicate and clean data
│  │  └─ Enrich with business logic
│  └─ dbt test --select silver
│
├─ Task 7-8: dbt_run_gold + dbt_test_gold
│  ├─ dbt run --select gold
│  │  ├─ Aggregate to hourly OHLCV (Open, High, Low, Close, Volume)
│  │  └─ Aggregate sensor health metrics
│  └─ dbt test --select gold
│
├─ Task 9: record_pipeline_metrics
│  ├─ Record execution time
│  ├─ Record row counts
│  └─ Write audit record to pipeline_runs table
│
└─ Task 10: notify_on_failure (branch)
   └─ IF any task failed: send alert (email, Slack, etc.)
```

### Phase 4: Data Transformation with dbt

```
BRONZE LAYER (Views on raw data)
├─ raw_market_ticks
│  └─ SELECT * FROM external storage
│
└─ raw_sensor_readings
   └─ SELECT * FROM external storage

SILVER LAYER (Incremental, deduplicated, cleansed)
├─ market_ticks_dedup
│  ├─ Remove duplicate ticks
│  ├─ Fill missing data
│  └─ Materialized as INCREMENTAL
│
├─ market_ticks_enriched
│  ├─ Add derived columns (daily_return, price_bucket)
│  └─ Join with reference data
│
├─ sensor_readings_dedup
│  ├─ Remove duplicates
│  └─ Materialized as INCREMENTAL
│
└─ sensor_readings_enriched
   ├─ Calculate moving averages
   ├─ Detect anomalies
   └─ Add metadata

GOLD LAYER (Aggregate tables for reporting/ML)
├─ market_ohlcv_hourly
│  ├─ Group by symbol, hour
│  ├─ Calculate Open, High, Low, Close, Volume
│  ├─ Materialized as TABLE (fully refreshed)
│  └─ Indexes on symbol, timestamp for fast queries
│
└─ sensor_health_hourly
   ├─ Group by sensor_id, hour
   ├─ Calculate avg temp, humidity, uptime %
   ├─ Materialized as TABLE
   └─ Ready for reporting/dashboards
```

---

## 🚀 Prerequisites

### System Requirements

- **Docker Engine** ≥ 24 with Docker Compose V2
- **RAM**: 8 GB minimum available to Docker (16 GB recommended)
- **Disk**: 10+ GB free space for volumes
- **Ports available**: 8080, 5555, 9000, 9001, 3000, 9090, 9091, 8765, 5432, 6379

### Check Prerequisites

```bash
# Check Docker
docker --version        # Should be 24.0.0+
docker compose version  # Should be v2.x.x

# Check available RAM
docker system info | grep Memory

# Check ports are free
lsof -i :8080          # Should show nothing
lsof -i :5432          # Should show nothing
```

---

## 📝 Step-by-Step Setup & Running

### Step 1: Clone & Configure

```bash
cd /Users/mind/Projects/dbt-ingestion-system

# Copy environment template
cp .env.example .env

# Review and edit if needed (for dev/local: defaults are fine)
# For production: change all passwords!
cat .env
```

**Key environment variables**:

```bash
# Database
PG_ROOT_PASSWORD=postgres_root              # PostgreSQL root password
AIRFLOW_DB_PASSWORD=airflow_password        # Airflow metadata DB
AIRFLOW_ADMIN_PASSWORD=admin                # Airflow UI login

# MinIO (S3-compatible storage)
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin123              # Min 8 characters

# dbt
DBT_DB_PASSWORD=dbt_password

# Grafana
GRAFANA_PASSWORD=admin
```

### Step 2: Build Custom Docker Images

```bash
# Build all custom images (ingestion service, websocket producer, dbt)
make build

# Or manually:
docker compose build
```

**What gets built**:

- `ingestion-platform-producer:latest` – WebSocket data generator
- `ingestion-platform-ingestion:latest` – Ingestion buffering service
- `ingestion-platform-dbt:latest` – dbt with profiles configured

### Step 3: Start All Services

```bash
# Start everything in detached mode
make up

# Or manually:
docker compose up -d --remove-orphans

# Wait 60 seconds for Airflow to initialize its database
sleep 60

# Check that all services are running
make ps
# Or: docker compose ps
```

**Expected output** (~60 seconds):

```
NAME                           IMAGE                                    STATUS
airflow-init                   apache/airflow:2.9.2-python3.12         Exited
airflow-scheduler              apache/airflow:2.9.2-python3.12         Up
airflow-triggerer              apache/airflow:2.9.2-python3.12         Up
airflow-webserver              apache/airflow:2.9.2-python3.12         Up
airflow-worker                 apache/airflow:2.9.2-python3.12         Up
dbt                            ingestion-platform-dbt:latest           Exit (tools only)
flower                         apache/airflow:2.9.2-python3.12         Up
grafana                        grafana/grafana:latest                   Up
ingestion-service              ingestion-platform-ingestion:latest     Up
minio                          minio/minio:latest                       Up
postgres                       postgres:16.4-alpine                    Up
prometheus                     prom/prometheus:latest                   Up
redis                          redis:7.2-alpine                        Up
websocket-producer             ingestion-platform-producer:latest      Up
```

### Step 4: Access the UIs

Open these in your browser:

| Service             | URL                   | Login                      |
| ------------------- | --------------------- | -------------------------- |
| **Airflow UI**      | http://localhost:8080 | admin / admin              |
| **MinIO Console**   | http://localhost:9001 | minioadmin / minioadmin123 |
| **Grafana**         | http://localhost:3000 | admin / admin              |
| **Flower** (Celery) | http://localhost:5555 | —                          |
| **Prometheus**      | http://localhost:9090 | —                          |
| **WebSocket API**   | ws://localhost:8765   | —                          |

---

## 🔍 Monitoring & Verification

### 1. Check Container Logs

```bash
# Tail all services
make logs

# Tail specific service
docker compose logs -f ingestion-service
docker compose logs -f airflow-scheduler
docker compose logs -f airflow-worker
docker compose logs -f websocket-producer
```

### 2. Check Data Flow in Real-Time

**Terminal 1** – Watch ingestion metrics:

```bash
# See ingestion service receiving and flushing records
docker compose logs -f ingestion-service | grep -E "FLUSH|received|error"
```

**Terminal 2** – Watch WebSocket producer:

```bash
docker compose logs -f websocket-producer
```

**Terminal 3** – Watch Airflow scheduler:

```bash
docker compose logs -f airflow-scheduler
```

### 3. Verify Pipeline Runs

**In Airflow UI** (http://localhost:8080):

1. Click **DAGs** in left sidebar
2. Find **ingestion_pipeline**
3. Click it → you'll see the DAG graph
4. Click **Graph** tab to see task dependencies
5. Click **Calendar** to see past runs
6. Click **Logs** on a failed task to debug

### 4. Check Database Tables

```bash
# Connect to Postgres
docker compose exec postgres psql -U airflow -d ingestion

# Inside psql:
\dt                          -- List all tables
\dt bronze.*                 -- List bronze schema tables
\dt silver.*                 -- List silver schema tables
\dt gold.*                   -- List gold schema tables

SELECT COUNT(*) FROM bronze.raw_market_ticks;
SELECT COUNT(*) FROM silver.market_ticks_dedup;
SELECT COUNT(*) FROM gold.market_ohlcv_hourly;

-- Check pipeline audit
SELECT * FROM audit.pipeline_runs ORDER BY run_date DESC LIMIT 5;

-- Exit psql
\q
```

### 5. Check MinIO Files

**Via MinIO Console** (http://localhost:9001):

1. Login: minioadmin / minioadmin123
2. Click **Buckets** → **bronze**
3. Explore folder structure: `/market_tick/{YYYY-MM-DD}/{HH}/` and `/sensor_reading/{YYYY-MM-DD}/{HH}/`
4. Download files to inspect JSON content

**Via CLI**:

```bash
# List files (requires mc CLI tool, not pre-installed)
docker compose exec minio mc ls minio/bronze/
```

### 6. Check Prometheus Metrics

Visit http://localhost:9090 and search for:

- `ingestion_records_received_total` – records from WebSocket
- `ingestion_records_flushed_total` – records written to MinIO
- `airflow_dag_run` – Airflow execution metrics

### 7. View Grafana Dashboards

Visit http://localhost:3000 (admin/admin):

- Explore pre-built dashboards (if configured)
- Create new dashboard with Prometheus as data source
- Query examples:
  - `rate(ingestion_records_received_total[1m])` – records/sec
  - `airflow_dag_duration_seconds` – DAG run time

---

## 🎯 Common Workflows

### Wait for First DAG Run

DAGs typically run on their first scheduled interval. To manually trigger:

1. **Via Airflow UI**:
   - Go to http://localhost:8080
   - Find **ingestion_pipeline**
   - Click **▶ Trigger DAG**
   - Watch the DAG run in real-time

2. **Via CLI**:

   ```bash
   # Trigger a DAG run
   docker compose exec airflow-scheduler airflow dags trigger ingestion_pipeline

   # List recent DAG runs
   docker compose exec airflow-scheduler airflow dags list-runs --dag-id ingestion_pipeline
   ```

### View a Specific Task Log

```bash
# Find run_id from UI or CLI, then:
docker compose exec airflow-scheduler airflow tasks logs ingestion_pipeline load_bronze_to_postgres 2024-06-03T12:30:00+00:00
```

### Test dbt Models Manually

```bash
# Run dbt models directly (outside Airflow)
make dbt-run

# Or manually:
docker compose --profile tools run --rm dbt run --select bronze

# Test specific models
docker compose --profile tools run --rm dbt test --select bronze

# Generate dbt docs
docker compose --profile tools run --rm dbt docs generate
```

### Check Data Quality

```bash
# Connect to Postgres and run queries
docker compose exec postgres psql -U airflow -d ingestion -c "
  SELECT
    'bronze.raw_market_ticks' as table_name,
    COUNT(*) as row_count,
    MIN(timestamp) as earliest,
    MAX(timestamp) as latest
  FROM bronze.raw_market_ticks
  UNION ALL
  SELECT
    'silver.market_ticks_dedup',
    COUNT(*),
    MIN(timestamp),
    MAX(timestamp)
  FROM silver.market_ticks_dedup;
"
```

### Scale the Ingestion Service

To handle more data, increase buffer size/flush intervals:

```bash
# Edit environment variables in docker-compose.yml or .env:
FLUSH_INTERVAL_S=60              # Flush every 60s instead of 30s
FLUSH_BATCH_SIZE=5000            # Flush at 5000 records instead of 1000
BATCH_SIZE=50                    # Generate 50 records/tick instead of 10
TICK_INTERVAL_MS=100             # Ticks every 100ms instead of 500ms
```

Then restart:

```bash
docker compose restart ingestion-service websocket-producer
```

---

## 🐛 Troubleshooting

### Airflow Not Starting / Initialization Hangs

```bash
# Airflow needs time to initialize (60 seconds typical)
# Check logs
docker compose logs airflow-init
docker compose logs airflow-scheduler

# Force re-init (destructive – loses Airflow metadata)
docker compose down -v
docker compose up -d
sleep 90
```

### MinIO Connection Refused

```bash
# MinIO not ready or crashed
docker compose logs minio

# Check if endpoint is correct in docker-compose.yml
# Should be: http://minio:9000 (internal), not localhost

# Restart MinIO
docker compose restart minio
```

### Database Connection Errors

```bash
# Postgres not ready
docker compose logs postgres

# Wait a bit longer before triggering DAG
sleep 30

# Check database exists
docker compose exec postgres psql -U postgres -l
```

### DAG Tasks Failing

```bash
# Check task logs in Airflow UI → DAG → task → Logs
# Or via CLI:
docker compose exec airflow-scheduler airflow tasks logs \
  ingestion_pipeline \
  load_bronze_to_postgres \
  2024-06-03T12:00:00+00:00

# Common issues:
# - dbt model syntax error: check models/ folder
# - table doesn't exist: ensure bronze layer ran first
# - permission denied: check user/schema ownership
```

### No Data Flowing

```bash
# Check WebSocket producer is generating
docker compose logs websocket-producer | grep "TICK\|record"

# Check ingestion service is receiving
docker compose logs ingestion-service | grep "received\|FLUSH"

# Check MinIO has files
docker compose exec minio ls /data/bronze/

# If stuck: restart the stack
docker compose restart websocket-producer ingestion-service
```

### Out of Memory

```bash
# Reduce batch sizes and buffer in .env
BATCH_SIZE=5                      # From 10 to 5
FLUSH_BATCH_SIZE=500              # From 1000 to 500

# Or increase Docker memory limits in Docker Desktop:
# Settings → Resources → Memory: 16 GB
```

---

## 🛑 Cleanup & Shutdown

### Stop Services (Keep Data)

```bash
make down
# or: docker compose down
```

### Stop & Remove Everything (Destructive)

```bash
make clean
# or: docker compose down -v
```

### Reset to Fresh State

```bash
# Stop everything
docker compose down -v

# Rebuild images
docker compose build

# Start fresh
docker compose up -d
```

---

## 📊 Understanding the dbt Models

### Bronze Schema (Views)

Raw data directly from MinIO files. These are **external table views** – they don't store data, just reference files.

```sql
-- bronze.raw_market_ticks
SELECT * FROM s3_path WHERE event_type = 'market_tick'

-- bronze.raw_sensor_readings
SELECT * FROM s3_path WHERE event_type = 'sensor_reading'
```

### Silver Schema (Incremental)

Cleaned, deduplicated, enriched data. Only new/changed records processed each run.

```sql
-- silver.market_ticks_dedup
-- Removes duplicate price points for same symbol at same time
-- Materialized as INCREMENTAL table

-- silver.market_ticks_enriched
-- Adds calculated fields: price_bucket, daily_return, etc.

-- silver.sensor_readings_dedup
-- Removes duplicate sensor readings

-- silver.sensor_readings_enriched
-- Adds anomaly detection, moving averages
```

### Gold Schema (Aggregate Tables)

Business-level aggregates ready for reporting/dashboards/ML.

```sql
-- gold.market_ohlcv_hourly
-- Hourly candlesticks: Open, High, Low, Close, Volume
-- Grouped by: symbol, hour
-- Ready for time-series analysis, charting

-- gold.sensor_health_hourly
-- Hourly sensor metrics: avg temp, humidity, uptime %
-- Grouped by: sensor_id, hour
-- Ready for SLA monitoring, alerting
```

---

## 🔌 API & Testing

### Test WebSocket Producer Directly

```bash
# From your local machine (install websocat first)
brew install websocat

# Connect and receive live data
websocat ws://localhost:8765

# Output (every 500ms):
# {"event_type":"market_tick","symbol":"BTC-USD","price":45234.123,...}
# {"event_type":"sensor_reading","sensor_id":"SENSOR-001","temp":23.4,...}
```

### Programmatic Access to PostgreSQL

```bash
# From Python
import psycopg2

conn = psycopg2.connect(
    host="localhost",
    port=5432,
    database="ingestion",
    user="airflow",
    password="airflow_password"
)

cursor = conn.cursor()
cursor.execute("SELECT COUNT(*) FROM silver.market_ticks_dedup")
print(cursor.fetchone())
cursor.close()
conn.close()
```

### Programmatic Access to MinIO

```bash
# From Python
import boto3

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin123"
)

response = s3.list_objects_v2(Bucket="bronze", Prefix="market_tick/")
for obj in response["Contents"]:
    print(obj["Key"])
```

---

## 📈 Production Considerations

### Security

- Change all passwords in `.env` before deploying
- Use Docker secrets instead of environment variables
- Enable Airflow authentication (LDAP, OAuth)
- Use private container registries
- Enable TLS for all connections

### Scalability

- Run multiple Airflow workers on separate machines
- Use managed PostgreSQL (AWS RDS, Google Cloud SQL)
- Use managed MinIO or S3 instead of local MinIO
- Add Kubernetes for container orchestration
- Use dbt cloud for dbt management

### Monitoring

- Set up alerting on Prometheus metrics
- Add PagerDuty/Opsgenie for critical alerts
- Monitor ingestion lag (time from generation to Bronze)
- Set up SLOs for data freshness

### Data Governance

- Add data lineage tracking (OpenMetadata, Collibra)
- Implement row-level security at the database level
- Add automated data quality tests
- Track sensitive data and mask appropriately

---

## 🎓 Next Steps

1. **Verify everything is running**: Check all UIs are accessible
2. **Trigger first pipeline**: Manually run `ingestion_pipeline` DAG
3. **Query results**: Check tables in PostgreSQL for data
4. **Explore dashboards**: Set up Grafana visualizations
5. **Customize models**: Edit dbt models in `models/` folder to match your use case
6. **Add real data sources**: Replace WebSocket producer with your data
7. **Set up alerting**: Configure Airflow notifications and alerts

---

## 📚 File Reference

| File                    | Purpose                            |
| ----------------------- | ---------------------------------- |
| `docker-compose.yml`    | Service definitions and networking |
| `.env.example`          | Configuration template             |
| `producer.py`           | WebSocket data generator           |
| `ingestion.py`          | Ingestion buffering service        |
| `ingestion_pipeline.py` | Airflow DAG orchestration          |
| `dbt_project.yml`       | dbt project configuration          |
| `profiles.yml`          | dbt database connection profile    |
| `models/bronze/`        | Raw dbt views                      |
| `models/silver/`        | Cleaned dbt incremental models     |
| `models/gold/`          | Aggregate dbt tables               |
| `Makefile`              | Helper commands                    |

---

## 💬 Commands Quick Reference

```bash
# Setup
make env                              # Create .env file
make build                            # Build Docker images
make up                               # Start all services

# Monitoring
make logs                             # Tail all service logs
make ps                               # Show container status

# Database
docker compose exec postgres psql -U airflow -d ingestion

# dbt
make dbt-run                          # Run dbt models
make dbt-test                         # Test dbt models
make dbt-debug                        # Debug dbt connection

# Airflow
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow dags trigger ingestion_pipeline

# Cleanup
make down                             # Stop services (keep data)
make clean                            # Stop and remove everything

# Help
make help                             # Show all Makefile commands
```

---

**Last Updated**: June 2026  
**Version**: 1.0.0
