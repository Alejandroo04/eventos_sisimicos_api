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

2. Levanta toda la solución:

   ```bash
   docker compose up
   ```

   Esto inicia MongoDB, Redis, la API, los workers de ingesta y procesamiento y
   Airflow. El compose trae valores por defecto, así que **arranca desde cero aunque
   no exista `.env`**. Para un arranque mínimo (servicios obligatorios del enunciado):

   ```bash
   docker compose up mongodb redis api ingestion
   ```

3. (Opcional) Crea los índices de MongoDB manualmente. Es idempotente y los workers ya
   lo hacen al arrancar:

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

Con el stack levantado (`docker compose up`), la API queda en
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
    --profile observability up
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

# Guía de pruebas (tutorial)

Cómo verificar **toda** la solución, requisito por requisito. Cada bloque es
copy‑paste. Asume Docker + Docker Compose instalados.

> Notas de plataforma: `curl` viene en Windows 10+, macOS y Linux. Para consultar
> MongoDB se usa `mongosh` **dentro del contenedor** (`docker exec`), así no necesitas
> instalar nada local.

---

## 0. Prerrequisitos

```bash
docker --version
docker compose version
```

Opcional (para tests y lint locales): Python 3.12 (o 3.11) y un entorno virtual.

---

## 1. Levantar la solución

```bash
docker compose up        # añade -d para segundo plano
```

Esto inicia: `mongodb`, `redis`, `api`, `ingestion`, `processing` y Airflow
(`airflow-postgres`, `airflow-init`, `airflow-scheduler`, `airflow-webserver`).
No necesitas crear `.env`: el compose trae valores por defecto.

Arranque mínimo (solo lo obligatorio del enunciado):

```bash
docker compose up mongodb redis api ingestion
```

---

## 2. Verificar estado

```bash
docker compose ps
```

Espera a que `quipux-api` y `quipux-mongodb` estén `healthy`. La API queda en
`http://localhost:8000` y su documentación interactiva en `http://localhost:8000/docs`.

```bash
curl -s http://localhost:8000/health
# {"status":"ok","mongo":"up"}
```

---

## 3. Probar la API REST (§4)

### Lista paginada
```bash
curl -s "http://localhost:8000/earthquakes?page=1&page_size=5"
# {"items":[...],"total":N,"page":1,"page_size":5,"pages":...}
```

### Filtros + ordenamiento
```bash
# Magnitud >= 2, ordenado por magnitud descendente
curl -s "http://localhost:8000/earthquakes?min_magnitude=2&sort_by=magnitude&order=desc"

# Por región (substring, case-insensitive)
curl -s "http://localhost:8000/earthquakes?region=alaska"

# Rango temporal (ISO 8601)
curl -s "http://localhost:8000/earthquakes?start_time=2026-01-01T00:00:00Z"
```

### Validación de parámetros (Pydantic → 422)
```bash
curl -s -o /dev/null -w "%{http_code}\n" "http://localhost:8000/earthquakes?sort_by=xxx"      # 422
curl -s -o /dev/null -w "%{http_code}\n" "http://localhost:8000/earthquakes?page_size=999"     # 422
```

### Detalle y 404
```bash
# Toma un event_id real de la lista y consúltalo
curl -s "http://localhost:8000/earthquakes/<event_id>"
curl -s -o /dev/null -w "%{http_code}\n" "http://localhost:8000/earthquakes/inexistente"  # 404
```

### Métricas y reportes
```bash
curl -s "http://localhost:8000/metrics"                 # ventanas horarias
curl -s "http://localhost:8000/metrics/2026-06-17T10"   # una ventana (404 si no existe)
curl -s "http://localhost:8000/reports"                 # reportes (vacío hasta correr el DAG)
```

---

## 4. Ingesta y deduplicación (§3.1)

```bash
docker compose logs ingestion | grep ingest_cycle
```
Verás líneas JSON con `received / new / updated / errors`. En el **primer** poll los
eventos son `new`; en el **segundo** (3 min después, o reiniciando el worker) los mismos
eventos salen como `updated` y `new=0` → **no se duplican**.

Forzar un segundo ciclo sin esperar 3 min:
```bash
docker compose restart ingestion
docker compose logs ingestion | grep ingest_cycle | tail -2
```

---

## 5. Persistencia: colecciones e índices (§3.3)

```bash
docker exec quipux-mongodb mongosh quipux_sismos --quiet --eval '
  print("colecciones:", db.getCollectionNames().join(", "));
  print("earthquakes:", db.earthquakes.countDocuments());
  print("indices:", db.earthquakes.getIndexes().map(i=>i.name).join(", "));
  printjson(db.earthquakes.findOne({}, {_id:0}));
'
```
Esperado: colecciones `earthquakes`, `metrics`, `hourly_reports`; índice único
`uniq_event_id`, índices de tiempo/magnitud, compuesto y `geo_2dsphere`.

---

## 6. Procesamiento en tiempo real (§3.2)

```bash
docker exec quipux-mongodb mongosh quipux_sismos --quiet --eval '
  db.metrics.find({}, {_id:0}).forEach(d=>printjson(d));
'
```
Cada documento es una ventana horaria con `earthquake_count`, `sum_magnitude`,
`max_magnitude`, `min_magnitude` y `buckets` (distribución por rangos). El promedio se
expone en la API (`avg_magnitude = sum/count`). La suma de `earthquake_count` debe
coincidir con el nº de eventos con magnitud no nula.

---

## 7. Airflow — reporte horario (§5)

UI: `http://localhost:8080` (usuario `admin`, clave `admin`).

Disparar el DAG por CLI y verificar:
```bash
docker exec quipux-airflow-scheduler airflow dags trigger hourly_report

# tras unos segundos:
docker exec quipux-mongodb mongosh quipux_sismos --quiet --eval '
  db.hourly_reports.find({}, {_id:0}).forEach(d=>printjson(d));
'
curl -s "http://localhost:8000/reports"
```
El reporte trae `report_date`, `total_events`, `average_magnitude`, `max_magnitude` y
`top_locations`. **Idempotencia**: re-disparar el DAG reemplaza el documento de la
ventana (no crea duplicados).

---

## 8. Event-driven + WebSocket (N3)

Estado del bus y del consumer group:
```bash
docker exec quipux-redis redis-cli XLEN earthquakes:new
docker exec quipux-redis redis-cli XLEN earthquakes:live
docker exec quipux-redis redis-cli XPENDING earthquakes:new processing   # pending = 0
```

WebSocket en vivo (elige una opción):
```bash
# Opción A: wscat (Node)
npx -y wscat -c ws://localhost:8000/ws/earthquakes

# Opción B: Python (pip install websockets) — recibe y muestra un evento
python - <<'PY'
import asyncio, json, websockets, redis.asyncio as aioredis
async def main():
    async with websockets.connect("ws://localhost:8000/ws/earthquakes") as ws:
        await asyncio.sleep(0.6)
        r = aioredis.from_url("redis://localhost:6379/0", decode_responses=True)
        await r.xadd("earthquakes:live", {"data": json.dumps({"event_id":"WSTEST","magnitude":9.9})})
        print("RECIBIDO:", await asyncio.wait_for(ws.recv(), timeout=10))
asyncio.run(main())
PY
```

Resiliencia del consumer group: al reiniciar `processing`, los eventos no confirmados se
reprocesan (no se pierden):
```bash
docker compose restart processing
docker compose logs processing | grep consumer_started
```

---

## 9. Observabilidad — Prometheus + Grafana (N2)

```bash
docker compose -f docker-compose.yml -f docker-compose.observability.yml \
    --profile observability up -d
```

- Prometheus: `http://localhost:9090` → Status → Targets (todos `UP`).
  ```bash
  curl -s "http://localhost:9090/api/v1/query?query=sum(events_ingested_total)"
  ```
- Grafana: `http://localhost:3000` (`admin`/`admin`) → dashboard
  **"Quipux — Eventos sísmicos"** (eventos ingeridos, latencia de procesamiento,
  magnitud promedio, latencia USGS).

---

## 10. Capa analítica — Parquet (N4)

```bash
docker exec quipux-airflow-scheduler airflow dags trigger parquet_export

# verificar archivos particionados por día:
find data/parquet -name "*.parquet"
```

Consultar el dataset (con DuckDB o pyarrow):
```bash
python - <<'PY'
import pyarrow.dataset as ds
t = ds.dataset("data/parquet", format="parquet", partitioning="hive").to_table()
print("filas:", t.num_rows, "| columnas:", t.column_names)
PY
```
```sql
-- o con DuckDB:
SELECT event_date, count(*) FROM read_parquet('data/parquet/**/*.parquet', hive_partitioning=true)
GROUP BY event_date;
```

---

## 11. Tests automatizados y calidad

```bash
python -m venv .venv
. .venv/Scripts/activate          # Windows;  en Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt

ruff check .
black --check .
pytest                            # 70 tests
```
Los tests de integración (Mongo/Redis) se **omiten** si no hay infraestructura. Para
ejercerlos con el stack levantado:
```bash
MONGO_URI=mongodb://localhost:27017 pytest        # Linux/macOS
$env:MONGO_URI="mongodb://localhost:27017"; pytest # PowerShell
```

---

## 12. Colección Postman

Importa `postman/quipux_sismos.postman_collection.json` en Postman. Ajusta la variable
`base_url` (por defecto `http://localhost:8000`) y ejecuta las peticiones de la colección.

---

## 13. Smoke test desde cero (entrega)

```bash
docker compose -f docker-compose.yml -f docker-compose.observability.yml \
    --profile observability down -v
docker compose up -d
docker compose ps      # esperar healthy
curl -s http://localhost:8000/health
```

---

## 14. Troubleshooting

- **Falla un `docker pull` con error de DNS/CloudFront**: es intermitente; reintenta el
  pull del servicio afectado (`docker compose pull <servicio>`) o `docker pull <imagen>`.
- **Airflow consume mucha RAM**: levanta solo lo obligatorio con
  `docker compose up mongodb redis api ingestion` y arranca Airflow aparte cuando lo
  necesites.
- **El feed USGS no devuelve eventos**: la ventana `all_hour` puede traer pocos o ningún
  sismo según la hora; vuelve a intentar más tarde. La lógica no depende del volumen.
- **Puertos ocupados** (8000/8080/9090/3000/27017/6379): libéralos o ajusta el mapeo de
  puertos en el compose.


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
make up            # toda la solución (docker compose up)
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
