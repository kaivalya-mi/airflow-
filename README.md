# Ingestion Platform

A production-grade, fully Dockerised data ingestion pipeline demonstrating the
complete flow from a real-time WebSocket source through a Bronze/Silver/Gold
medallion architecture, orchestrated by Apache Airflow and transformed by dbt.

---

## Architecture

```
WebSocket Producer
      │  (synthetic market ticks + IoT sensor readings)
      │
      ▼
Ingestion Service ──────────────────────► MinIO (Bronze)
  • Buffers records in memory               raw NDJSON files partitioned by
  • Flushes every 30 s or 1000 records      event_type / date / hour
  • Prometheus metrics on :9091
      │
      │ (Airflow triggers every 5 min)
      ▼
Airflow DAG: ingestion_pipeline
  ┌─────────────────────────────────────────────────────────────┐
  │ 1. check_minio_health                                       │
  │ 2. load_bronze_to_postgres   ← reads new files, inserts    │
  │    into bronze.raw_market_ticks / raw_sensor_readings       │
  │ 3. dbt run  --select bronze  ← staging views               │
  │ 4. dbt test --select bronze                                 │
  │ 5. dbt run  --select silver  ← incremental dedup + enrich  │
  │ 6. dbt test --select silver                                 │
  │ 7. dbt run  --select gold    ← OHLCV + sensor health       │
  │ 8. dbt test --select gold                                   │
  │ 9. record_pipeline_metrics   ← audit table write           │
  │10. notify_on_failure (branch)                               │
  └─────────────────────────────────────────────────────────────┘
      │
      ▼
PostgreSQL
  bronze.*   – raw partitioned tables
  silver.*   – deduplicated + enriched (incremental)
  gold.*     – OHLCV candlesticks, sensor health summaries
      │
      ▼
Grafana dashboards ← Prometheus ← ingestion-service metrics
```

---

## Services

| Service | Image | Port(s) |
|---|---|---|
| websocket-producer | local build | 8765 |
| ingestion-service | local build | 9091 (metrics) |
| postgres | postgres:16.4-alpine | 5432 |
| redis | redis:7.2-alpine | – |
| minio | minio/minio | 9000 (API), 9001 (UI) |
| airflow-webserver | apache/airflow:2.9.2 | 8080 |
| airflow-scheduler | apache/airflow:2.9.2 | – |
| airflow-worker | apache/airflow:2.9.2 | – |
| airflow-triggerer | apache/airflow:2.9.2 | – |
| flower | apache/airflow:2.9.2 | 5555 |
| dbt | local build | tools profile only |
| prometheus | prom/prometheus | 9090 |
| grafana | grafana/grafana | 3000 |

---

## Quick Start

### Prerequisites
- Docker Engine ≥ 24 with Compose V2
- 8 GB RAM available to Docker
- Ports 8080, 5555, 9000, 9001, 3000, 9090, 9091, 8765 free

### 1. Clone and configure
```bash
git clone <repo> && cd ingestion-platform
cp .env.example .env
# Edit .env – change passwords for any environment beyond local dev
```

### 2. Build images
```bash
make build
# or: docker compose build
```

### 3. Start the stack
```bash
make up
# Wait ~60 s for Airflow to finish its DB migration (watch: make logs)
```

### 4. Verify services
| UI | URL | Default credentials |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Grafana | http://localhost:3000 | admin / admin |
| Flower (Celery) | http://localhost:5555 | – |
| Prometheus | http://localhost:9090 | – |

### 5. Trigger the DAG manually
```
Airflow UI → DAGs → ingestion_pipeline → Trigger DAG
```
Or wait for the 5-minute schedule to fire automatically.

---

## Project Structure

```
ingestion-platform/
├── docker-compose.yml
├── .env.example
├── Makefile
├── scripts/
│   └── init_postgres.sh         # multi-db + user setup
│
├── services/
│   ├── websocket_producer/
│   │   ├── producer.py          # asyncio WebSocket server
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   │
│   ├── ingestion_service/
│   │   ├── ingestion.py         # WS consumer + MinIO writer
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   │
│   └── dbt_project/
│       ├── dbt_project.yml
│       ├── profiles.yml
│       ├── Dockerfile
│       └── models/
│           ├── bronze/          # staging views over raw tables
│           │   ├── sources.yml
│           │   ├── stg_market_ticks.sql
│           │   └── stg_sensor_readings.sql
│           ├── silver/          # incremental dedup + enrichment
│           │   ├── schema.yml
│           │   ├── silver_market_ticks.sql
│           │   └── silver_sensor_readings.sql
│           └── gold/            # aggregate serving tables
│               ├── gold_market_ohlcv_hourly.sql
│               └── gold_sensor_health_hourly.sql
│
├── airflow/
│   ├── dags/
│   │   └── ingestion_pipeline.py
│   ├── requirements.txt
│   └── logs/                    # auto-created by Airflow
│
└── infra/
    ├── prometheus/
    │   └── prometheus.yml
    └── grafana/
        ├── dashboards/
        │   └── ingestion.json
        └── provisioning/
            ├── datasources/prometheus.yml
            └── dashboards/dashboards.yml
```

---

## Data Flow in Detail

### WebSocket Producer (`producer.py`)
Runs an asyncio WebSocket server that broadcasts JSON envelopes every 500 ms.
Each envelope contains a batch of 10 mixed records:
- **market_tick** – random-walk price, bid/ask, volume for 5 crypto pairs
- **sensor_reading** – temperature, humidity, pressure, GPS for 20 sensors

Every record has a UUID `event_id` and `produced_at` ISO timestamp.

**To swap in a real data source:** replace the `_market_tick()` / `_sensor_reading()`
functions with a Kafka consumer loop, REST poll, or hardware serial reader.
The WebSocket server layer stays the same.

### Ingestion Service (`ingestion.py`)
- Maintains a persistent WebSocket connection with auto-reconnect
- Two flush triggers (whichever fires first):
  - **Time-based:** every `FLUSH_INTERVAL_S` seconds (default 30 s)
  - **Size-based:** when buffer reaches `FLUSH_BATCH_SIZE` records (default 1000)
- Writes NDJSON files to MinIO with Hive-style partition paths:
  `event_type=market_tick/date=2025-06-01/hour=14/batch_20250601T143022_abc.ndjson`
- Exposes Prometheus counters for records received, flushed, errors, reconnects

### Airflow DAG (`ingestion_pipeline.py`)
Runs on a 5-minute cron. Key design choices:
- **Watermark table** (`public.minio_watermarks`) prevents re-processing files
- **Partitioned tables** in bronze (`PARTITION BY RANGE (produced_at)`) – Airflow
  auto-creates monthly partitions
- **DockerOperator for dbt** – dbt runs in its own isolated image, not in the
  Airflow worker's Python environment
- **TriggerRule.ALL_DONE** on the metrics task ensures audit rows are written
  even on partial failures
- Branch operator routes to `notify_on_failure` if any task failed

### dbt Models
```
Bronze (views)       → cast types, filter invalid rows
Silver (incremental) → deduplicate by event_id, compute derived metrics
                       market: spread, price_change_pct
                       sensor: z-score anomaly detection, battery flag
Gold (tables)        → hourly OHLCV candlesticks
                       hourly sensor health summaries with error rates
```

---

## Extending the Platform

### Add a new data source
1. Add a new generator function in `producer.py` (new `event_type`)
2. Add a new target table in `init_postgres.sh`
3. Add the insert branch in `load_bronze_to_postgres()` in the DAG
4. Create `models/bronze/stg_<new>.sql`, `models/silver/silver_<new>.sql`,
   `models/gold/gold_<new>.sql`

### Add Kafka
Replace the WebSocket producer with a Kafka producer:
- Add `confluentinc/cp-kafka` + `confluentinc/cp-zookeeper` to `docker-compose.yml`
- Replace the ingestion service WS consumer with a `confluent-kafka` consumer loop
- The MinIO flush logic stays identical

### Add Apache Spark
- Add a `bitnami/spark` service to docker-compose
- Use `SparkSubmitOperator` in the DAG for heavy batch transforms that are too
  slow for dbt (e.g. geospatial joins, ML feature engineering)
- Spark reads Parquet from MinIO; writes results back to MinIO or Postgres

### Add Apache Iceberg
- Replace NDJSON writes with Iceberg table writes using `pyiceberg`
- Configure a REST catalog pointing at MinIO
- dbt can query Iceberg via `trino` adapter

### Production hardening checklist
- [ ] Replace all default passwords in `.env`
- [ ] Generate a real `AIRFLOW_FERNET_KEY` (`make airflow-fernet`)
- [ ] Enable AIRFLOW__SMTP__* or Slack webhook for real alerts
- [ ] Set MinIO to multi-node / erasure-coded mode
- [ ] Add Postgres replication or switch to RDS
- [ ] Configure Prometheus alerting rules + Alertmanager
- [ ] Restrict Docker socket access (use Docker-in-Docker or Kubernetes instead)
- [ ] Add TLS termination (nginx/traefik in front of all services)

---

## Useful Commands

```bash
make help           # list all make targets
make logs           # tail all container logs
make ps             # container status
make pg-shell       # psql into ingestion database
make dbt-debug      # test dbt connection
make dbt-run        # run all dbt models manually
make dbt-test       # run all dbt tests
make minio-init     # create buckets if missing
make clean          # destroy all containers AND data volumes
```
