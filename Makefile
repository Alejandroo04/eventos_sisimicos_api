# Atajos del proyecto. Uso: `make <target>`.
COMPOSE = docker compose
OBS = $(COMPOSE) -f docker-compose.yml -f docker-compose.observability.yml

.PHONY: help up down obs obs-down logs ps build test lint fmt init-db smoke clean

help: ## Lista los targets disponibles
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

up: ## Levanta toda la solución (mongo, redis, api, ingestion, processing, airflow)
	$(COMPOSE) up -d

down: ## Baja el stack
	$(COMPOSE) down

obs: ## Levanta la solución + observabilidad (Prometheus + Grafana)
	$(OBS) --profile observability up -d

obs-down: ## Baja solución + observabilidad
	$(OBS) --profile observability down

logs: ## Sigue los logs de todos los servicios
	$(COMPOSE) logs -f

ps: ## Estado de los contenedores
	$(COMPOSE) ps

build: ## Construye las imágenes
	$(COMPOSE) build

test: ## Ejecuta la suite de pruebas
	pytest

lint: ## Linter + formato (check)
	ruff check .
	black --check .

fmt: ## Aplica formato y autofixes
	ruff check --fix .
	black .

init-db: ## Crea los índices de MongoDB (idempotente)
	python -m scripts.init_db

smoke: ## Smoke test: arranque limpio desde cero
	$(COMPOSE) down -v
	$(COMPOSE) up -d

clean: ## Baja todo y elimina volúmenes (incluida observabilidad)
	$(OBS) --profile observability down -v
