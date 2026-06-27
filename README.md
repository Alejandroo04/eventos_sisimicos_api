# Quipux — Procesamiento de eventos sísmicos en tiempo real

Sistema que consume el feed público de USGS, procesa eventos sísmicos en (near) tiempo
real, los persiste en MongoDB, genera reportes periódicos con Airflow y lo expone vía
FastAPI. Todo el stack se levanta con Docker Compose.

> El desarrollo se realizó por fases incrementales (ver el historial de commits y la
> sección "Estado de las fases").

## Stack

- **Python 3.12** · FastAPI + Uvicorn
- **MongoDB** (Motor async en la app, PyMongo sync en Airflow)
- **Redis 7** (event bus con Streams + caché cache-aside)
- **Apache Airflow 2.x** (LocalExecutor, metadatos en Postgres)
- **Docker + Docker Compose**
- structlog · Prometheus + Grafana (observabilidad) · ruff + black + pre-commit

## Estructura

```
src/            código de la aplicación (config, models, database, repositories,
                clients, events, services, api, workers, utils)
airflow/dags/   DAGs de Airflow (reporte horario, export analítico)
deploy/         Dockerfiles (app y airflow)
observability/  Prometheus + Grafana (overlay L2)
tests/          pruebas unitarias e integración
postman/        colección Postman
docs/           diagrama y documentación de arquitectura
scripts/        utilidades (p. ej. bootstrap de índices)
```

Más detalle de la arquitectura en [`docs/architecture.md`](docs/architecture.md).

## Puesta en marcha (desarrollo)

1. Copia las variables de entorno de ejemplo:

   ```bash
   cp .env.example .env
   ```

2. Levanta la infraestructura base (MongoDB + Redis):

   ```bash
   docker compose up mongodb redis
   ```

   El núcleo completo (a medida que se implementan las fases) se levanta con el perfil
   `core`. Hoy incluye MongoDB, Redis y el **worker de ingesta**, que crea los índices,
   consulta el feed USGS cada `POLL_INTERVAL_SECONDS` (180 s) y hace upsert con dedup
   por `event_id`:

   ```bash
   docker compose --profile core up
   ```

   El compose trae valores por defecto, así que arranca desde cero aunque no exista
   `.env`.

3. (Opcional) Crea los índices de MongoDB manualmente. Es idempotente y el worker de
   ingesta ya lo hace al arrancar:

   ```bash
   python -m scripts.init_db
   ```

## Entorno local de desarrollo (lint y tests)

```bash
python -m venv .venv
. .venv/Scripts/activate        # Windows (PowerShell/Git Bash)
pip install -r requirements.txt -r requirements-dev.txt
ruff check .
black --check .
pytest
```

## Configuración

Toda la configuración se lee de variables de entorno (sin credenciales hardcodeadas).
Consulta [`.env.example`](.env.example) para el listado de variables.

## Estado de las fases

- [x] **Fase 0** — Setup del repositorio (estructura, compose base, tooling).
- [x] **Fase 1** — Núcleo de datos: configuración (pydantic-settings), logging
  estructurado (structlog/JSON), modelos Pydantic v2 (`earthquake`, `metric`,
  `report`), cliente Motor singleton con lifespan, índices idempotentes e
  interfaces de repositorio (Protocols, DIP).
- [x] **Fase 2** — Cliente USGS (httpx con timeout + reintentos), `EarthquakeRepository`
  con upsert/dedup por `event_id`, servicio de ingesta (poll periódico, transform
  GeoJSON→dominio, emisión de eventos nuevos vía handler inyectado), worker
  dockerizado y servicio `ingestion` en compose.
- [x] **Fase 3** — Procesamiento en tiempo real: `MetricRepository` con update atómico
  (`$inc`/`$max`/`$min`) por ventana horaria, `MetricsService` (clasificación por
  buckets) y `ProcessingService` (omite magnitud nula, seam para el stream en vivo).
  El procesamiento se invoca en línea desde la ingesta; el promedio se deriva en
  lectura.
- [x] **Fase 4** — API REST (FastAPI): app con lifespan (cliente Motor), routers de
  `earthquakes` (filtros, orden por whitelist y paginación `limit/offset` con `total`),
  `metrics`, `reports` y `health`; schemas Pydantic de request/respuesta; OpenAPI en
  `/docs`; manejo de errores (404, 422, 503). Servicio `api` en compose.
- [x] **Fase 5** — Airflow (LocalExecutor + metadatos en Postgres): servicios
  `airflow-postgres`, `airflow-init`, `airflow-scheduler` y `airflow-webserver` en
  compose con `Dockerfile.airflow`; DAG horario `hourly_report` que agrega la ventana
  anterior, calcula `top_locations` por frecuencia de `region` y hace upsert idempotente
  en `hourly_reports`.
- [x] **Fase 6 (L1)** — Caché Redis cache-aside en `/metrics` y `/reports` (TTL
  configurable, degradación elegante si Redis falla) y logging estructurado con contexto
  (`service`, `run_id` en la ingesta; `service`, `request_id` por petición en la API).
  Cliente Motor como pool único (singleton) y Pydantic v2 en toda la frontera.
- [x] **Fase 7 (L2)** — Observabilidad: API instrumentada con Prometheus en
  `/internal/metrics`, métricas custom en ingesta/procesamiento (`events_ingested_total`,
  `events_processed_total`, `processing_latency_seconds`, `usgs_request_seconds`,
  `earthquake_magnitude`) expuestas por el worker, y overlay
  `docker-compose.observability.yml` con Prometheus + Grafana (datasource y dashboard
  provisionados).
- [x] **Fase 8 (L3)** — Event-driven: `events/redis_bus.py` (Redis Streams + consumer
  group con recuperación de pendientes). La ingesta publica en `earthquakes:new` y un
  worker `processing` independiente consume y actualiza métricas; WebSocket
  `/ws/earthquakes` reenvía `earthquakes:live`. La lógica de métricas no cambió.
- [x] **Fase 9 (L4)** — Arquitectura analítica en [`docs/architecture.md`](docs/architecture.md)
  (separación OLTP/OLAP, medallion bronze/silver/gold, datasets ML, dashboards) +
  DAG diario `parquet_export` que exporta `earthquakes` a Parquet particionado por día
  en `data/parquet/` (idempotente por partición, consultable con DuckDB/pyarrow).
- [x] **Fase 10** — Calidad y entregables: suite de tests (unit + integración), README
  completo con decisiones justificadas, colección Postman, diagrama de arquitectura
  (Mermaid + SVG) y `Makefile`.

## API

Con el stack levantado (`docker compose --profile core up`), la API queda en
`http://localhost:8000`:

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/health` | Liveness + readiness de MongoDB |
| GET | `/earthquakes` | Lista paginada con filtros y orden |
| GET | `/earthquakes/{event_id}` | Detalle de un evento |
| GET | `/metrics` | Métricas por ventana horaria (última o rango) |
| GET | `/metrics/{window}` | Métrica de una ventana (`2026-06-17T10`) |
| GET | `/reports` | Reportes horarios (último o rango) |
| GET | `/reports/{report_date}` | Reporte de una ventana |
| WS | `/ws/earthquakes` | Stream de eventos sísmicos en vivo (L3) |
| GET | `/internal/metrics` | Métricas Prometheus de la API (L2) |

Documentación interactiva (Swagger UI) en `http://localhost:8000/docs`.

El WebSocket `/ws/earthquakes` emite cada evento nuevo en cuanto el worker de
procesamiento lo publica (se puede probar con `wscat -c ws://localhost:8000/ws/earthquakes`).

## Airflow

La UI de Airflow queda en `http://localhost:8080` (usuario/clave por defecto:
`admin`/`admin`). El DAG `hourly_report` corre cada hora (`@hourly`, `catchup=False`):
agrega la ventana horaria anterior de `earthquakes`, calcula `top_locations` por
frecuencia de `region` y hace upsert idempotente en `hourly_reports` (re-ejecutar no
duplica). Para dispararlo manualmente:

```bash
docker exec quipux-airflow-scheduler airflow dags trigger hourly_report
```

## Observabilidad (L2)

Overlay opcional con Prometheus + Grafana:

```bash
docker compose -f docker-compose.yml -f docker-compose.observability.yml \
    --profile core --profile observability up
```

- Prometheus en `http://localhost:9090` (scrapea la API en `/internal/metrics` y el
  worker de ingesta en `:9001`).
- Grafana en `http://localhost:3000` (`admin`/`admin`) con datasource y dashboard
  "Quipux — Eventos sísmicos" provisionados (eventos ingeridos, latencia de
  procesamiento, magnitud promedio, latencia USGS).

Filtros de `/earthquakes`: `min_magnitude`, `max_magnitude`, `start_time`, `end_time`
(ISO 8601), `region`, `location` (substring case-insensitive), `sort_by` ∈
{`event_time`, `magnitude`}, `order` ∈ {`asc`, `desc`}, `page` (≥1), `page_size`
(≤200).

## Colección Postman

En [`postman/quipux_sismos.postman_collection.json`](postman/quipux_sismos.postman_collection.json)
hay una colección con todos los endpoints. Impórtala en Postman y ajusta la variable
`base_url` (por defecto `http://localhost:8000`).

## Tests

```bash
pip install -r requirements.txt -r requirements-dev.txt
ruff check .
black --check .
pytest
```

La suite combina **tests unitarios** (modelos, transformación GeoJSON, buckets, cliente
USGS mockeado con `httpx.MockTransport`, lógica de métricas, caché) e **integración**
(creación idempotente de índices, dedup de ingesta, métricas incrementales, API con
`httpx.ASGITransport`, cache-aside con Redis, bus de Redis Streams). Los tests de
integración se **omiten automáticamente** si MongoDB/Redis no están accesibles, así que
`pytest` pasa también sin infraestructura. Para ejercerlos, levanta MongoDB y Redis y
exporta `MONGO_URI=mongodb://localhost:27017`.

## Diagrama de arquitectura

Diagrama (Mermaid, renderizado por GitHub) y propuesta analítica en
[`docs/architecture.md`](docs/architecture.md); export en
[`docs/architecture.svg`](docs/architecture.svg).

## Atajos (Makefile)

```bash
make up            # núcleo (docker compose --profile core up)
make down          # baja el stack
make obs           # núcleo + observabilidad (Prometheus + Grafana)
make logs          # logs de todos los servicios
make test          # pytest
make lint          # ruff + black --check
make fmt           # ruff --fix + black
make init-db       # crea índices (idempotente)
make smoke         # down -v + up limpio del núcleo
```

## Decisiones técnicas y justificaciones

> **Por qué MongoDB.** Los eventos sísmicos son documentos semiestructurados y de esquema
> variable (campos opcionales como `mag`); MongoDB absorbe escrituras de streaming con
> baja fricción y el `upsert` por `event_id` resuelve deduplicación y revisiones de
> eventos en una sola operación. Las métricas por ventana horaria mapean naturalmente a un
> documento actualizable atómicamente, y el *aggregation framework* cubre los reportes.
> Para volumen histórico, el *sharding* ofrece escalado horizontal.
>
> **Modelado e índices.** `earthquakes` indexa `event_id` (único, dedup), `event_time`
> (rangos/orden, el acceso más frecuente), `magnitude`, y un compuesto
> `(event_time, magnitude)` para el patrón filtro temporal + umbral de magnitud; `geo`
> 2dsphere habilita consultas geoespaciales. `metrics` usa la ventana como `_id` para
> acceso directo O(1). `hourly_reports` usa la ventana como `_id` para que el DAG sea
> idempotente.
>
> **Métricas en tiempo real.** Se actualizan incrementalmente con operadores atómicos
> (`$inc`, `$max`, `$min`) guardando `sum_magnitude` y `earthquake_count`; el promedio se
> deriva en lectura para evitar *drift* de punto flotante y condiciones de carrera. Así se
> evita recalcular la colección completa por evento.
>
> **Diseño desacoplado (SOLID).** El patrón Repository con inyección de dependencias
> invierte la dependencia hacia interfaces (DIP). El bus de eventos (Redis Streams)
> desacopla ingesta de procesamiento: cada servicio tiene una única responsabilidad y se
> escala de forma independiente. Cambiar a Kafka sería sustituir un adaptador sin tocar la
> lógica de negocio.
>
> **Redis Streams sobre Kafka.** Para este volumen, Redis Streams ofrece procesamiento
> orientado a eventos con *consumer groups*, *replay* y *backpressure*, reutilizando el
> Redis de caché y reduciendo la complejidad operativa. Kafka queda como ruta de escalado
> para *throughput* muy alto y retención prolongada.

### Gotchas del feed USGS contemplados

- Coordenadas GeoJSON en orden `[longitud, latitud, profundidad]` (no invertir).
- `time`/`updated` en epoch **milisegundos** → `datetime` UTC.
- El feed `all_hour` reenvía la última hora: la dedup por `event_id` es obligatoria.
- USGS **revisa** eventos: el `upsert` actualiza; `ingested_at` se preserva con
  `$setOnInsert`.
- `mag` puede ser `null` → opcional y excluido del cálculo de métricas.
- `region` = texto tras `" of "` en `place` (heurística), o `place` completo.
