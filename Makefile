# =============================================================================
# Ingestion Platform – Makefile
# =============================================================================
.PHONY: help build up down restart logs ps clean dbt-debug dbt-run dbt-test \
        minio-init ws-test pg-shell airflow-fernet

COMPOSE        := docker compose
COMPOSE_PROD   := $(COMPOSE) -f docker-compose.yml
DBT_RUN        := $(COMPOSE) --profile tools run --rm dbt

# ── Colours ──────────────────────────────────────────────────────────────────
BOLD  := $(shell tput bold 2>/dev/null || echo "")
RESET := $(shell tput sgr0 2>/dev/null || echo "")
GREEN := $(shell tput setaf 2 2>/dev/null || echo "")

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
	  | awk 'BEGIN {FS = ":.*?## "}; {printf "$(GREEN)%-22s$(RESET) %s\n", $$1, $$2}'

# ── Lifecycle ─────────────────────────────────────────────────────────────────

env: ## Copy .env.example → .env (skip if already exists)
	@test -f .env || (cp .env.example .env && echo ".env created – review it before proceeding")

build: env ## Build all custom images
	$(COMPOSE_PROD) build

up: env ## Start all services (detached)
	$(COMPOSE_PROD) up -d --remove-orphans
	@echo ""
	@echo "$(BOLD)Services starting…$(RESET)"
	@echo "  Airflow  → http://localhost:8080  (admin / $${AIRFLOW_ADMIN_PASSWORD:-admin})"
	@echo "  MinIO    → http://localhost:9001  ($${MINIO_ACCESS_KEY:-minioadmin} / $${MINIO_SECRET_KEY:-minioadmin})"
	@echo "  Grafana  → http://localhost:3000  (admin / $${GRAFANA_PASSWORD:-admin})"
	@echo "  Flower   → http://localhost:5555"
	@echo "  Prometheus → http://localhost:9090"

down: ## Stop and remove containers (keep volumes)
	$(COMPOSE_PROD) down

restart: ## Restart all services
	$(COMPOSE_PROD) restart

logs: ## Tail logs for all services (ctrl+c to stop)
	$(COMPOSE_PROD) logs -f

ps: ## Show container status
	$(COMPOSE_PROD) ps

clean: ## Remove containers AND volumes (destructive!)
	@echo "$(BOLD)WARNING: This will delete all data volumes!$(RESET)"
	@read -p "Are you sure? [y/N] " ans && [ "$$ans" = "y" ] && \
		$(COMPOSE_PROD) down -v --remove-orphans || echo "Aborted."

# ── dbt ──────────────────────────────────────────────────────────────────────

dbt-debug: ## Run dbt debug (connection test)
	$(DBT_RUN) dbt debug

dbt-run: ## Run all dbt models
	$(DBT_RUN) dbt run

dbt-test: ## Run all dbt tests
	$(DBT_RUN) dbt test

dbt-docs: ## Generate and serve dbt docs (opens browser)
	$(DBT_RUN) dbt docs generate
	$(DBT_RUN) dbt docs serve --port 8888

# ── Utilities ─────────────────────────────────────────────────────────────────

minio-init: ## Create bronze bucket in MinIO (if not already created by ingestion service)
	@docker run --rm --network ingestion-platform_default \
		--entrypoint /bin/sh minio/mc \
		-c "mc alias set local http://minio:9000 $${MINIO_ACCESS_KEY:-minioadmin} $${MINIO_SECRET_KEY:-minioadmin} && \
		    mc mb --ignore-existing local/bronze && \
		    mc mb --ignore-existing local/silver && \
		    mc mb --ignore-existing local/gold && \
		    echo 'Buckets ready'"

ws-test: ## Connect to WebSocket producer and print 3 messages (requires websocat)
	@which websocat >/dev/null 2>&1 || (echo "Install websocat: cargo install websocat" && exit 1)
	websocat -n1 ws://localhost:8765 | head -3 | python3 -m json.tool

pg-shell: ## Open a psql shell in the ingestion database
	$(COMPOSE_PROD) exec postgres psql -U postgres -d ingestion

airflow-fernet: ## Generate a new Fernet key for AIRFLOW_FERNET_KEY
	python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
