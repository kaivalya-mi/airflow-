#!/usr/bin/env bash
# =============================================================================
# Postgres Initialisation Script
# Runs once on first container start (docker-entrypoint-initdb.d)
# =============================================================================
set -euo pipefail

echo ">>> Creating databases and roles..."

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-EOSQL

    -- ── Databases ──────────────────────────────────────────────────────────

    -- Airflow metadata database
    CREATE DATABASE airflow
        WITH OWNER = postgres
        ENCODING = 'UTF8'
        LC_COLLATE = 'en_US.utf8'
        LC_CTYPE   = 'en_US.utf8'
        TEMPLATE   = template0;

    -- Application data database (bronze / silver / gold schemas live here)
    CREATE DATABASE ingestion
        WITH OWNER = postgres
        ENCODING = 'UTF8'
        LC_COLLATE = 'en_US.utf8'
        LC_CTYPE   = 'en_US.utf8'
        TEMPLATE   = template0;

    -- ── Roles ──────────────────────────────────────────────────────────────

    -- Airflow service account
    CREATE ROLE airflow WITH LOGIN PASSWORD 'airflow_password';
    GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;
    GRANT ALL PRIVILEGES ON DATABASE ingestion TO airflow;

    -- dbt service account (read/write to bronze/silver/gold schemas only)
    CREATE ROLE dbt WITH LOGIN PASSWORD 'dbt_password';
    GRANT CONNECT ON DATABASE ingestion TO dbt;

    -- Read-only role for BI tools / Grafana
    CREATE ROLE readonly_user WITH LOGIN PASSWORD 'readonly_password';
    GRANT CONNECT ON DATABASE ingestion TO readonly_user;

EOSQL

echo ">>> Configuring ingestion database..."

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname ingestion <<-EOSQL

    -- ── Schemas ────────────────────────────────────────────────────────────
    CREATE SCHEMA IF NOT EXISTS bronze;
    CREATE SCHEMA IF NOT EXISTS silver;
    CREATE SCHEMA IF NOT EXISTS gold;

    -- ── Grant dbt full access to all three schemas ─────────────────────────
    GRANT ALL ON SCHEMA bronze TO dbt;
    GRANT ALL ON SCHEMA silver TO dbt;
    GRANT ALL ON SCHEMA gold   TO dbt;
    ALTER DEFAULT PRIVILEGES IN SCHEMA bronze GRANT ALL ON TABLES TO dbt;
    ALTER DEFAULT PRIVILEGES IN SCHEMA silver GRANT ALL ON TABLES TO dbt;
    ALTER DEFAULT PRIVILEGES IN SCHEMA gold   GRANT ALL ON TABLES TO dbt;

    -- ── Grant airflow access (needed for audit writes) ─────────────────────
    GRANT ALL ON SCHEMA bronze TO airflow;
    GRANT ALL ON SCHEMA silver TO airflow;
    GRANT ALL ON SCHEMA gold   TO airflow;
    GRANT ALL ON SCHEMA public TO airflow;
    ALTER DEFAULT PRIVILEGES IN SCHEMA bronze GRANT ALL ON TABLES TO airflow;
    ALTER DEFAULT PRIVILEGES IN SCHEMA silver GRANT ALL ON TABLES TO airflow;
    ALTER DEFAULT PRIVILEGES IN SCHEMA gold   GRANT ALL ON TABLES TO airflow;
    ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO airflow;
    ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO airflow;

    -- ── Grant readonly access ──────────────────────────────────────────────
    GRANT USAGE ON SCHEMA bronze TO readonly_user;
    GRANT USAGE ON SCHEMA silver TO readonly_user;
    GRANT USAGE ON SCHEMA gold   TO readonly_user;
    ALTER DEFAULT PRIVILEGES IN SCHEMA bronze GRANT SELECT ON TABLES TO readonly_user;
    ALTER DEFAULT PRIVILEGES IN SCHEMA silver GRANT SELECT ON TABLES TO readonly_user;
    ALTER DEFAULT PRIVILEGES IN SCHEMA gold   GRANT SELECT ON TABLES TO readonly_user;

EOSQL

echo ">>> Postgres initialisation complete"
