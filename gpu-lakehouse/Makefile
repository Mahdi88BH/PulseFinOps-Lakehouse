SHELL := /bin/bash
COMPOSE := docker compose

.PHONY: help up down ps logs tree test lint postgres loader live-loader kafka debezium-register seaweedfs buckets spark bronze silver gold dq airflow airflow-trigger thrift thrift-query superset superset-bootstrap streamlit streamlit-screenshots exports opencloud sync-exports verify-opencloud clean

help: ## List available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

up: ## Start all services
	$(COMPOSE) up -d

down: ## Stop and remove containers (keeps volumes)
	$(COMPOSE) down

ps: ## Show service status
	$(COMPOSE) ps

logs: ## Tail logs (make logs SERVICE=spark)
	$(COMPOSE) logs -f $(SERVICE)

tree: ## Print the repository tree
	find . -not -path './.git/*' -not -path './.venv/*' | sort

test: ## Run pytest
	python -m pytest -q

lint: ## Compile-check all Python files
	python -m compileall -q scripts spark streamlit tests airflow/dags superset

postgres: ## Phase 1: start Postgres
	$(COMPOSE) up -d postgres

loader: ## Phase 1: run the bulk CSV loader (manual fallback)
	$(COMPOSE) run --rm loader python /app/scripts/load_all.py

live-loader: ## Phase 11: hydrate Postgres incrementally for live CDC
	$(COMPOSE) run --rm loader

kafka: ## Phase 2: start Kafka + Debezium
	$(COMPOSE) up -d kafka debezium-connect

debezium-register: ## Phase 2: register the Postgres connector
	bash debezium/register-connector.sh

seaweedfs: ## Phase 3: start SeaweedFS
	$(COMPOSE) up -d seaweedfs

buckets: ## Phase 3: create the 5 S3 buckets
	$(COMPOSE) run --rm s3-init

spark: ## Phase 3: start Spark
	$(COMPOSE) up -d spark

bronze: ## Phase 4: run the Bronze streaming job
	$(COMPOSE) exec spark spark-submit /opt/app/spark/streaming_bronze.py

silver: ## Phase 5: run the Silver build
	$(COMPOSE) exec spark spark-submit /opt/app/spark/silver_build.py

gold: ## Phase 6: run the Gold build
	$(COMPOSE) exec spark spark-submit /opt/app/spark/gold_build.py

dq: ## Phase 7: run the DQ gate (Silver + current Gold)
	$(COMPOSE) exec spark spark-submit /opt/app/spark/dq_gate.py --require-gold

airflow: ## Phase 7: start Airflow
	$(COMPOSE) up -d airflow

airflow-trigger: ## Phase 7: trigger the silver_to_gold DAG once
	$(COMPOSE) exec airflow airflow dags trigger silver_to_gold

thrift: ## Phase 8: start the Spark Thrift Server
	$(COMPOSE) up -d spark-thrift

thrift-query: ## Phase 8: smoke-test the Thrift Server from Superset
	$(COMPOSE) exec superset python /opt/superset/verify_thrift.py

superset: ## Phase 8: start Superset
	$(COMPOSE) up -d superset

superset-bootstrap: ## Phase 8: (re)create Superset DB/datasets/dashboards
	$(COMPOSE) exec superset python /opt/superset/bootstrap_superset.py

streamlit: ## Phase 9: start Streamlit
	$(COMPOSE) up -d streamlit

streamlit-screenshots: ## Phase 9: capture page PNGs with Playwright (host)
	python scripts/capture_streamlit_screenshots.py

exports: ## Phase 10: regenerate Gold CSVs, node YAML and SQL copies
	$(COMPOSE) exec spark spark-submit /opt/app/spark/export_assets.py --exports-dir /tmp/exports
	mkdir -p exports/sql exports/reports exports/yaml
	$(COMPOSE) cp spark:/tmp/exports/. exports/
	cp init.sql exports/sql/init.sql
	cp sql/analytics.sql exports/sql/analytics.sql

opencloud: ## Phase 10: start Nextcloud
	$(COMPOSE) up -d nextcloud

sync-exports: ## Phase 10: upload ./exports to Nextcloud over WebDAV (host)
	NEXTCLOUD_URL=$${NEXTCLOUD_URL:-http://localhost:$${NEXTCLOUD_PORT:-8085}} bash opencloud/sync.sh

verify-opencloud: ## Phase 10: PROPFIND a synced report (expect 207)
	bash opencloud/verify.sh

clean: ## Remove local Python caches only (no Docker volumes)
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	find . -type d -name .pytest_cache -prune -exec rm -rf {} +
