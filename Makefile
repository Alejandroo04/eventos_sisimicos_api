# Atajos del proyecto. Uso: `make <target>`.
COMPOSE = docker compose
OBS = $(COMPOSE) -f docker-compose.yml -f docker-compose.observability.yml

.PHONY: help up down obs obs-down logs ps build test lint fmt init-db smoke clean

help: ## Lista los targets disponibles
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

up: ## Levanta el núcleo (mongo, redis, api, ingestion, processing, airflow)
	$(COMPOSE) --profile core up -d

down: ## Baja el stack del núcleo
	$(COMPOSE) --profile core down

obs: ## Levanta núcleo + observabilidad (Prometheus + Grafana)
	$(OBS) --profile core --profile observability up -d

obs-down: ## Baja núcleo + observabilidad
	$(OBS) --profile core --profile observability down

logs: ## Sigue los logs de todos los servicios
	$(COMPOSE) --profile core logs -f

ps: ## Estado de los contenedores
	$(COMPOSE) --profile core ps

build: ## Construye las imágenes
	$(COMPOSE) --profile core build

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

smoke: ## Smoke test: arranque limpio del núcleo desde cero
	$(COMPOSE) --profile core down -v
	$(COMPOSE) --profile core up -d

clean: ## Baja todo y elimina volúmenes (incluida observabilidad)
	$(OBS) --profile core --profile observability down -v
